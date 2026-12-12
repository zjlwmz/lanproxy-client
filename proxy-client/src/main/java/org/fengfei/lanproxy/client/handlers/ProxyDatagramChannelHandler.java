package org.fengfei.lanproxy.client.handlers;

import java.net.InetSocketAddress;
import java.net.PortUnreachableException;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.fengfei.lanproxy.protocol.ProxyMessage;
import org.fengfei.lanproxy.protocol.UdpMessageCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.util.concurrent.ScheduledFuture;

/** Maintains the UDP tunnel and one backend socket per public UDP session. */
public class ProxyDatagramChannelHandler extends SimpleChannelInboundHandler<DatagramPacket> {
    private static final Logger logger = LoggerFactory.getLogger(ProxyDatagramChannelHandler.class);
    private static final byte[] EMPTY = new byte[0];
    private static final long KEEPALIVE = TimeUnit.SECONDS.toNanos(10);
    private static final long TIMEOUT = TimeUnit.SECONDS.toNanos(60);
    private static final int MAX_SESSIONS = 4096;

    private final String token;
    private final Map<String, Session> sessions = new LinkedHashMap<String, Session>(16, 0.75f, true);
    private ScheduledFuture<?> maintenance;
    private long lastRegistration;
    private boolean acknowledged;
    private boolean registered;

    public ProxyDatagramChannelHandler(String token) {
        this.token = token;
    }

    @Override
    public void channelActive(final ChannelHandlerContext ctx) throws Exception {
        maintenance = ctx.executor().scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                long now = System.nanoTime();
                expireIdleSessions(now);
                if (!acknowledged || now - lastRegistration >= KEEPALIVE) {
                    lastRegistration = now;
                    acknowledged = false;
                    ctx.writeAndFlush(UdpMessageCodec.encode(ctx.alloc(), ProxyMessage.C_TYPE_UDP_REGISTER,
                            lastRegistration, token, EMPTY));
                }
            }
        }, 0, 2, TimeUnit.SECONDS);
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        if (maintenance != null) {
            maintenance.cancel(false);
        }
        for (Session session : sessions.values()) {
            session.backend.channel().close();
        }
        sessions.clear();
        super.channelInactive(ctx);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
        ProxyMessage message = UdpMessageCodec.decode(packet.content());
        if (message == null) {
            return;
        }
        if (message.getType() == ProxyMessage.TYPE_UDP_REGISTER_ACK
                && message.getSerialNumber() == lastRegistration
                && token.equals(message.getUri()) && message.getData().length == 0) {
            acknowledged = true;
            if (!registered) {
                registered = true;
                logger.info("UDP registration confirmed by {}", ctx.channel().remoteAddress());
            }
        } else if (message.getType() == ProxyMessage.P_TYPE_UDP_TRANSFER) {
            forwardToLan(ctx, message);
        }
    }

    private void forwardToLan(ChannelHandlerContext ctx, ProxyMessage message) {
        String userId = UdpMessageCodec.sessionId(message.getUri(), token);
        byte[] data = message.getData();
        if (userId == null || data.length < 2) {
            return;
        }
        int routeLength = data[0] & 0xff;
        int payloadOffset = 1 + routeLength;
        int payloadLength = data.length - payloadOffset;
        if (routeLength == 0 || payloadLength <= 0 || payloadLength > UdpMessageCodec.MAX_PAYLOAD_SIZE) {
            return;
        }

        String route = new String(data, 1, routeLength, StandardCharsets.UTF_8);
        Session session = sessions.get(userId);
        long now = System.nanoTime();
        if (session != null && (!session.route.equals(route) || !session.backend.channel().isOpen()
                || now - session.lastActive >= TIMEOUT)) {
            sessions.remove(userId);
            session.backend.channel().close();
            session = null;
        }
        if (session == null) {
            InetSocketAddress destination = parseDestination(route);
            if (destination == null) {
                logger.debug("Invalid UDP LAN destination {}", route);
                return;
            }
            if (sessions.size() >= MAX_SESSIONS) {
                Iterator<Session> oldest = sessions.values().iterator();
                Session evicted = oldest.next();
                oldest.remove();
                evicted.backend.channel().close();
            }
            session = new Session(route, connectBackend(ctx.channel(), userId, destination));
            sessions.put(userId, session);
        }
        session.lastActive = now;
        sendToBackend(session, data, payloadOffset, payloadLength);
    }

    private ChannelFuture connectBackend(final Channel tunnel, final String userId, InetSocketAddress destination) {
        return new Bootstrap().group(tunnel.eventLoop()).channel(NioDatagramChannel.class)
                .option(ChannelOption.RCVBUF_ALLOCATOR,
                        new FixedRecvByteBufAllocator(UdpMessageCodec.RECEIVE_BUFFER_SIZE))
                .option(ChannelOption.SO_RCVBUF, UdpMessageCodec.RECEIVE_BUFFER_SIZE)
                .handler(new SimpleChannelInboundHandler<DatagramPacket>() {
                    @Override
                    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
                        Session session = sessions.get(userId);
                        int length = packet.content().readableBytes();
                        if (session == null || session.backend.channel() != ctx.channel() || !tunnel.isActive()
                                || length == 0 || length > UdpMessageCodec.MAX_PAYLOAD_SIZE) {
                            return;
                        }
                        session.lastActive = System.nanoTime();
                        byte[] payload = new byte[length];
                        packet.content().readBytes(payload);
                        tunnel.writeAndFlush(UdpMessageCodec.encode(tunnel.alloc(), ProxyMessage.P_TYPE_UDP_TRANSFER,
                                0, token + "@" + userId, payload));
                    }

                    @Override
                    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                        logger.debug("UDP backend channel error", cause);
                        ctx.close();
                    }
                }).connect(destination);
    }

    private void sendToBackend(Session session, final byte[] data, final int offset, final int length) {
        session.backend.addListener(new ChannelFutureListener() {
            @Override
            public void operationComplete(ChannelFuture future) {
                if (future.isSuccess() && future.channel().isActive()) {
                    future.channel().writeAndFlush(Unpooled.wrappedBuffer(data, offset, length));
                } else if (!future.isSuccess()) {
                    logger.debug("Could not connect UDP backend", future.cause());
                }
            }
        });
    }

    private static InetSocketAddress parseDestination(String route) {
        int separator = route.lastIndexOf(':');
        if (separator <= 0 || separator == route.length() - 1) {
            return null;
        }
        String host = route.substring(0, separator);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        try {
            int port = Integer.parseInt(route.substring(separator + 1));
            if (host.isEmpty() || port < 1 || port > 65535) {
                return null;
            }
            InetSocketAddress address = new InetSocketAddress(host, port);
            return address.isUnresolved() ? null : address;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private void expireIdleSessions(long now) {
        Iterator<Session> iterator = sessions.values().iterator();
        while (iterator.hasNext()) {
            Session session = iterator.next();
            if (now - session.lastActive >= TIMEOUT) {
                iterator.remove();
                session.backend.channel().close();
            }
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (!(cause instanceof PortUnreachableException)) {
            logger.debug("UDP tunnel channel error", cause);
            ctx.close();
        }
    }

    private static final class Session {
        private final String route;
        private final ChannelFuture backend;
        private long lastActive;

        private Session(String route, ChannelFuture backend) {
            this.route = route;
            this.backend = backend;
        }
    }
}
