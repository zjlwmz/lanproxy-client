package org.fengfei.lanproxy.protocol;

import java.nio.charset.StandardCharsets;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;

/** Datagram framing shared by the UDP tunnel endpoints. */
public final class UdpMessageCodec {
    public static final int RECEIVE_BUFFER_SIZE = 65536;
    public static final int MAX_PAYLOAD_SIZE = 65000;
    public static final int MAX_ROUTE_SIZE = 255;
    public static final int TOKEN_LENGTH = 36;
    private static final int HEADER_SIZE = 10; // type, serial number, URI length
    private static final int MAX_DATAGRAM_SIZE = 65507;

    private UdpMessageCodec() {
    }

    public static ByteBuf encode(ByteBufAllocator allocator, byte type, long serial, String uri, byte[] data) {
        byte[] uriBytes = uri.getBytes(StandardCharsets.UTF_8);
        int bodyLength = HEADER_SIZE + uriBytes.length + data.length;
        if (uriBytes.length > 255 || 4 + bodyLength > MAX_DATAGRAM_SIZE) {
            throw new IllegalArgumentException("UDP tunnel frame is too large");
        }

        ByteBuf out = allocator.ioBuffer(4 + bodyLength);
        out.writeInt(bodyLength);
        out.writeByte(type);
        out.writeLong(serial);
        out.writeByte(uriBytes.length);
        out.writeBytes(uriBytes);
        out.writeBytes(data);
        return out;
    }

    public static ProxyMessage decode(ByteBuf in) {
        if (in.readableBytes() < 4 + HEADER_SIZE || in.readableBytes() > MAX_DATAGRAM_SIZE) {
            return null;
        }
        if (in.readInt() != in.readableBytes()) {
            return null;
        }
        byte type = in.readByte();
        long serial = in.readLong();
        int uriLength = in.readUnsignedByte();
        if (uriLength > in.readableBytes()) {
            return null;
        }

        ProxyMessage message = new ProxyMessage();
        message.setType(type);
        message.setSerialNumber(serial);
        message.setUri(in.toString(in.readerIndex(), uriLength, StandardCharsets.UTF_8));
        in.skipBytes(uriLength);
        byte[] data = new byte[in.readableBytes()];
        in.readBytes(data);
        message.setData(data);
        return message;
    }

    public static String sessionId(String uri, String token) {
        if (uri.length() <= TOKEN_LENGTH + 1 || uri.charAt(TOKEN_LENGTH) != '@'
                || !uri.startsWith(token)) {
            return null;
        }
        return uri.substring(TOKEN_LENGTH + 1);
    }
}
