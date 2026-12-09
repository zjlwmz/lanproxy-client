package org.fengfei.lanproxy.client;

import java.net.InetSocketAddress;
import java.util.Arrays;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;

import org.fengfei.lanproxy.client.handlers.ClientChannelHandler;
import org.fengfei.lanproxy.client.handlers.ProxyDatagramChannelHandler;
import org.fengfei.lanproxy.client.handlers.RealServerChannelHandler;
import org.fengfei.lanproxy.client.listener.ChannelStatusListener;
import org.fengfei.lanproxy.common.Config;
import org.fengfei.lanproxy.common.container.Container;
import org.fengfei.lanproxy.common.container.ContainerHelper;
import org.fengfei.lanproxy.protocol.IdleCheckHandler;
import org.fengfei.lanproxy.protocol.ProxyMessage;
import org.fengfei.lanproxy.protocol.ProxyMessageDecoder;
import org.fengfei.lanproxy.protocol.ProxyMessageEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslHandler;

public class ProxyClientContainer implements Container, ChannelStatusListener {

    private static Logger logger = LoggerFactory.getLogger(ProxyClientContainer.class);

    private static final int MAX_FRAME_LENGTH = 1024 * 1024;

    private static final int LENGTH_FIELD_OFFSET = 0;

    private static final int LENGTH_FIELD_LENGTH = 4;

    private static final int INITIAL_BYTES_TO_STRIP = 0;

    private static final int LENGTH_ADJUSTMENT = 0;

    private NioEventLoopGroup workerGroup;

    private Bootstrap bootstrap;

    private Bootstrap realServerBootstrap;

    /** Client → Server UDP 数据通道 */
    private Bootstrap udpDataBootstrap;

    private Config config = Config.getInstance();

    private SSLContext sslContext;

    private long sleepTimeMill = 1000;

    /** Server 端 UDP 数据通道端口，默认 server.port + 10000 */
    private int serverUdpPort;

    /** Server 端地址 */
    private String serverHost;

    public ProxyClientContainer() {
        workerGroup = new NioEventLoopGroup();
        realServerBootstrap = new Bootstrap();
        realServerBootstrap.group(workerGroup);
        realServerBootstrap.channel(NioSocketChannel.class);
        realServerBootstrap.handler(new ChannelInitializer<SocketChannel>() {

            @Override
            public void initChannel(SocketChannel ch) throws Exception {
                ch.pipeline().addLast(new RealServerChannelHandler());
            }
        });

        bootstrap = new Bootstrap();
        bootstrap.group(workerGroup);
        bootstrap.channel(NioSocketChannel.class);
        bootstrap.handler(new ChannelInitializer<SocketChannel>() {

            @Override
            public void initChannel(SocketChannel ch) throws Exception {
                if (Config.getInstance().getBooleanValue("ssl.enable", false)) {
                    if (sslContext == null) {
                        sslContext = SslContextCreator.createSSLContext();
                    }

                    ch.pipeline().addLast(createSslHandler(sslContext));
                }
                ch.pipeline().addLast(new ProxyMessageDecoder(MAX_FRAME_LENGTH, LENGTH_FIELD_OFFSET, LENGTH_FIELD_LENGTH, LENGTH_ADJUSTMENT, INITIAL_BYTES_TO_STRIP));
                ch.pipeline().addLast(new ProxyMessageEncoder());
                ch.pipeline().addLast(new IdleCheckHandler(IdleCheckHandler.READ_IDLE_TIME, IdleCheckHandler.WRITE_IDLE_TIME - 10, 0));
                ch.pipeline().addLast(new ClientChannelHandler(realServerBootstrap, bootstrap, ProxyClientContainer.this));
            }
        });

        // UDP 数据通道 Bootstrap
        udpDataBootstrap = new Bootstrap();
        udpDataBootstrap.group(workerGroup);
        udpDataBootstrap.channel(NioDatagramChannel.class);
        udpDataBootstrap.option(ChannelOption.SO_RCVBUF, 65536);
        udpDataBootstrap.option(ChannelOption.SO_SNDBUF, 65536);
        udpDataBootstrap.handler(new ChannelInitializer<DatagramChannel>() {
            @Override
            protected void initChannel(DatagramChannel ch) {
                ch.pipeline().addLast(new ProxyDatagramChannelHandler());
            }
        });
    }

    @Override
    public void start() {
        serverHost = config.getStringValue("server.host");
        serverUdpPort = config.getIntValue("server.udp.port",
                config.getIntValue("server.port") + 10000);

        connectProxyServer();

        // 同时尝试连接 Server 的 UDP 数据通道
        connectUdpDataChannel();
    }

    private ChannelHandler createSslHandler(SSLContext sslContext) {
        SSLEngine sslEngine = sslContext.createSSLEngine();
        sslEngine.setUseClientMode(true);
        return new SslHandler(sslEngine);
    }

    private void connectProxyServer() {

        bootstrap.connect(config.getStringValue("server.host"), config.getIntValue("server.port")).addListener(new ChannelFutureListener() {

            @Override
            public void operationComplete(ChannelFuture future) throws Exception {
                if (future.isSuccess()) {

                    // 连接成功，向服务器发送客户端认证信息（clientKey）
                    ClientChannelMannager.setCmdChannel(future.channel());
                    ProxyMessage proxyMessage = new ProxyMessage();
                    proxyMessage.setType(ProxyMessage.C_TYPE_AUTH);
                    proxyMessage.setUri(config.getStringValue("client.key"));
                    future.channel().writeAndFlush(proxyMessage);
                    sleepTimeMill = 1000;
                    logger.info("connect proxy server success, {}", future.channel());
                } else {
                    logger.warn("connect proxy server failed", future.cause());

                    // 连接失败，发起重连
                    reconnectWait();
                    connectProxyServer();
                }
            }
        });
    }

    /** 连接 Server UDP 数据通道并注册 */
    private void connectUdpDataChannel() {
        try {
            ChannelFuture f = udpDataBootstrap.connect(new InetSocketAddress(serverHost, serverUdpPort)).sync();
            if (f.isSuccess()) {
                logger.info("connect server UDP data channel {}:{} success", serverHost, serverUdpPort);

                // 发送注册消息
                ProxyMessage register = new ProxyMessage();
                register.setType(ProxyMessage.C_TYPE_UDP_REGISTER);
                register.setSerialNumber(System.nanoTime());
                register.setUri(config.getStringValue("client.key"));
                register.setData(new byte[0]);
                // 编码后写入 DatagramPacket
                byte[] uriBytes = config.getStringValue("client.key").getBytes();
                int bodyLen = 1 + 8 + 1 + uriBytes.length;
                io.netty.buffer.ByteBuf buf = io.netty.buffer.Unpooled.buffer(4 + bodyLen);
                buf.writeInt(bodyLen);
                buf.writeByte(register.getType());
                buf.writeLong(register.getSerialNumber());
                buf.writeByte((byte) uriBytes.length);
                buf.writeBytes(uriBytes);
                java.net.SocketAddress remote = f.channel().remoteAddress();
                if (remote instanceof InetSocketAddress) {
                    f.channel().writeAndFlush(
                            new io.netty.channel.socket.DatagramPacket(buf, (InetSocketAddress) remote));
                }
            } else {
                logger.info("server UDP data channel not available at {}:{} (UDP support disabled)", serverHost, serverUdpPort);
            }
        } catch (Exception e) {
            logger.info("server UDP data channel connect skipped: {}", e.getMessage());
        }
    }

    @Override
    public void stop() {
        workerGroup.shutdownGracefully();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        reconnectWait();
        connectProxyServer();
    }

    private void reconnectWait() {
        try {
            if (sleepTimeMill > 60000) {
                sleepTimeMill = 1000;
            }

            synchronized (this) {
                sleepTimeMill = sleepTimeMill * 2;
                wait(sleepTimeMill);
            }
        } catch (InterruptedException e) {
        }
    }

    public static void main(String[] args) {

        ContainerHelper.start(Arrays.asList(new Container[] { new ProxyClientContainer() }));
    }

}
