package org.fengfei.lanproxy.protocol;

import io.netty.channel.Channel;
import io.netty.util.AttributeKey;

public interface Constants {

    public static final AttributeKey<Channel> NEXT_CHANNEL = AttributeKey.newInstance("nxt_channel");

    public static final AttributeKey<String> USER_ID = AttributeKey.newInstance("user_id");

    public static final AttributeKey<String> CLIENT_KEY = AttributeKey.newInstance("client_key");

    /** Channel 上缓存的 UDP 通道关联标识 */
    public static final AttributeKey<String> UDP_CHANNEL_CLIENT_KEY = AttributeKey.newInstance("udp_client_key");
}
