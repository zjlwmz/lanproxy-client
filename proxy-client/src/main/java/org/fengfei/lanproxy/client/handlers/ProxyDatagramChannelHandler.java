package org.fengfei.lanproxy.client.handlers;

import java.net.InetSocketAddress;
import java.util.concurrent.ConcurrentHashMap;

import org.fengfei.lanproxy.protocol.ProxyMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.util.concurrent.GenericFutureListener;

/**
 * Client 端：处理 Server 下发的 UDP 消息（经 Client 自己的 UDP 数据通道 DatagramChannel 收到）。
 *   1. TYPE_UDP_CONNECT → 建立 userId→(lanAddress) 会话
 *   2. P_TYPE_UDP_TRANSFER（uri 结尾 "@U2C"）→ 转发给内网真实 UDP 服务
 */
public class ProxyDatagramChannelHandler extends SimpleChannelInboundHandler<DatagramPacket> {

    private static Logger logger = LoggerFactory.getLogger(ProxyDatagramChannelHandler.class);

    private static final int TYPE_SIZE = 1;
    private static final int SERIAL_NUMBER_SIZE = 8;
    private static final int URI_LENGTH_SIZE = 1;

    /** userId → 会话（lan 地址 + 通道） */
    private static java.util.Map<String, Session> sessions = new ConcurrentHashMap<String, Session>();

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) throws Exception {
        ProxyMessage msg = decodeMsg(packet.content());
        if (msg == null) {
            logger.warn("client UDP: fail to decode message");
            return;
        }

        switch (msg.getType()) {
            case ProxyMessage.TYPE_UDP_CONNECT:
                handleConnect(ctx, msg);
                break;
            case ProxyMessage.P_TYPE_UDP_TRANSFER:
                handleTransfer(ctx, msg);
                break;
            default:
                logger.debug("client UDP ignore type {}", msg.getType());
                break;
        }
    }

    /**
     * Server 通知：新 UDP 会话，Client 要向 lanInfo 发包。
     * msg.uri = userId
     * msg.data = "ip:port" (UTF-8)
     */
    private void handleConnect(ChannelHandlerContext ctx, ProxyMessage msg) {
        String userId = msg.getUri();
        String lanInfo;
        try {
            lanInfo = new String(msg.getData(), "UTF-8");
        } catch (java.io.UnsupportedEncodingException e) {
            lanInfo = new String(msg.getData());
        }
        String[] parts = lanInfo.split(":");
        if (parts.length != 2) {
            logger.warn("UDP_CONNECT bad lanInfo {}", lanInfo);
            return;
        }
        String lanIp = parts[0];
        int lanPort = Integer.parseInt(parts[1]);
        InetSocketAddress lanAddr = new InetSocketAddress(lanIp, lanPort);

        if (!sessions.containsKey(userId)) {
            sessions.put(userId, new Session(lanAddr));
            logger.debug("client UDP session create userId={} -> {}", userId, lanAddr);
        }
    }

    /**
     * Server → Client → 内网：把 payload 写到内网 UDP 服务。
     * msg.uri = "userId@U2C"
     * msg.data = payload
     */
    private void handleTransfer(ChannelHandlerContext ctx, ProxyMessage msg) {
        String uri = msg.getUri();
        if (uri == null || !uri.endsWith("@U2C")) {
            logger.warn("UDP_TRANSFER invalid uri {}", uri);
            return;
        }
        String userId = uri.substring(0, uri.length() - 4);

        final Session session = sessions.get(userId);
        if (session == null) {
            logger.warn("UDP_TRANSFER no session for userId {}", userId);
            return;
        }

        final byte[] payload = msg.getData();
        if (payload == null || payload.length == 0) {
            return;
        }

        // 构造 DatagramPacket 发往内网服务（用 Server 传来的 UDP 数据通道写）
        // Client 端：收到外网用户 UDP 包后，Client 把 payload 转发给内网真实 UDP 服务。
        // 但现在 Client 还没有到内网 UDP 服务的通道！需要建立 Client→内网的 UDP DatagramChannel。
        // 简化方案：用同一个 DatagramChannel 直接写 DatagramPacket 到 lanAddr。
        // 收到内网 UDP 回复后再转发给 Server。
        try {
            if (session.lanChannel == null || !session.lanChannel.isActive()) {
                EventLoop group = ctx.channel().eventLoop();
                Bootstrap b = new Bootstrap();
                b.group(group).channel(NioDatagramChannel.class)
                        .option(ChannelOption.SO_RCVBUF, 65536)
                        .option(ChannelOption.SO_SNDBUF, 65536)
                        .handler(new LanUdpHandler(ctx.channel(), userId, session.lanAddr));
                ChannelFuture f = b.connect(session.lanAddr);
                f.addListener(new io.netty.util.concurrent.GenericFutureListener<ChannelFuture>() {
                    @Override
                    public void operationComplete(ChannelFuture future) {
                        if (future.isSuccess()) {
                            session.lanChannel = future.channel();
                            writeToLan(future.channel(), session.lanAddr, payload);
                        } else {
                            logger.warn("connect lan UDP channel failed", future.cause());
                        }
                    }
                });
            } else {
                writeToLan(session.lanChannel, session.lanAddr, payload);
            }
        } catch (Exception e) {
            logger.warn("handleTransfer error", e);
        }
    }

    private void writeToLan(Channel lanChannel, InetSocketAddress lanAddr, byte[] payload) {
        if (lanChannel == null || !lanChannel.isActive()) {
            return;
        }
        try {
            lanChannel.writeAndFlush(new DatagramPacket(Unpooled.copiedBuffer(payload), lanAddr));
        } catch (Exception e) {
            logger.warn("writeToLan error", e);
        }
    }

    /** 解析 ProxyMessage（DatagramPacket.content() 已经带了长度字段） */
    public static ProxyMessage decodeMsg(ByteBuf in) {
        try {
            if (in.readableBytes() < 4) {
                return null;
            }
            int frameLen = in.readInt();
            if (in.readableBytes() < frameLen) {
                return null;
            }
            ProxyMessage msg = new ProxyMessage();
            msg.setType(in.readByte());
            msg.setSerialNumber(in.readLong());
            int uriLen = in.readByte() & 0xFF;
            byte[] uriBytes = new byte[uriLen];
            in.readBytes(uriBytes);
            msg.setUri(new String(uriBytes));
            int dataLen = frameLen - TYPE_SIZE - SERIAL_NUMBER_SIZE - URI_LENGTH_SIZE - uriLen;
            if (dataLen > 0) {
                byte[] data = new byte[dataLen];
                in.readBytes(data);
                msg.setData(data);
            } else {
                msg.setData(new byte[0]);
            }
            return msg;
        } catch (Exception e) {
            logger.warn("decodeMsg error", e);
            return null;
        }
    }

    /** 手动编码 ProxyMessage 到 ByteBuf */
    public static ByteBuf encodeMsg(ProxyMessage msg) {
        byte[] uriBytes = msg.getUri() == null ? new byte[0] : msg.getUri().getBytes();
        byte[] dataBytes = msg.getData() == null ? new byte[0] : msg.getData();
        int bodyLen = 1 + 8 + 1 + uriBytes.length + dataBytes.length;

        ByteBuf buf = Unpooled.buffer(4 + bodyLen);
        buf.writeInt(bodyLen);
        buf.writeByte(msg.getType());
        buf.writeLong(msg.getSerialNumber());
        buf.writeByte((byte) uriBytes.length);
        buf.writeBytes(uriBytes);
        buf.writeBytes(dataBytes);
        return buf;
    }

    /** Client → 内网 UDP 服务通道的 handler：收到内网 UDP 回复后转发给 Server */
    public static class LanUdpHandler extends SimpleChannelInboundHandler<DatagramPacket> {

        /** Client → Server 的 UDP 数据通道 */
        private final Channel serverUdpChannel;

        /** 对应会话 userId */
        private final String userId;

        /** 内网真实服务地址（缓存用） */
        private final InetSocketAddress lanAddr;

        public LanUdpHandler(Channel serverUdpChannel, String userId, InetSocketAddress lanAddr) {
            this.serverUdpChannel = serverUdpChannel;
            this.userId = userId;
            this.lanAddr = lanAddr;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) throws Exception {
            // 内网 UDP 回复 → 封装 P_TYPE_UDP_TRANSFER → 发给 Server
            byte[] payload = new byte[packet.content().readableBytes()];
            packet.content().readBytes(payload);

            ProxyMessage reply = new ProxyMessage();
            reply.setType(ProxyMessage.P_TYPE_UDP_TRANSFER);
            reply.setSerialNumber(System.nanoTime());
            reply.setUri(userId + "@C2U"); // Client→Server→User
            reply.setData(payload);

            if (serverUdpChannel != null && serverUdpChannel.isActive()) {
                ByteBuf buf = encodeMsg(reply);
                java.net.SocketAddress remote = serverUdpChannel.remoteAddress();
                if (remote instanceof InetSocketAddress) {
                    serverUdpChannel.writeAndFlush(new DatagramPacket(buf, (InetSocketAddress) remote));
                }
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            logger.debug("LanUdpHandler exception", cause);
            ctx.close();
        }
    }

    /** UDP 会话：userId → 内网地址 + 到内网的通道 */
    public static class Session {
        public final InetSocketAddress lanAddr;
        public volatile Channel lanChannel;

        public Session(InetSocketAddress lanAddr) {
            this.lanAddr = lanAddr;
        }
    }
}
