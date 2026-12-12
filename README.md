# LanProxy 客户端

LanProxy 客户端运行在能够访问内网服务的机器上，主动连接 LanProxy 服务端，为该客户端配置的 TCP 和 UDP 隧道转发流量。建议客户端和服务端使用配套版本。[LanProxy 服务端 Releases](https://github.com/zjlwmz/lanproxy-server/releases)

## 安装和配置

1. 安装 Java 8，从 [客户端 Releases](https://github.com/zjlwmz/lanproxy-client/releases) 下载 `proxy-client-0.1.zip` 并解压。
2. 在服务端管理界面添加客户端，设置客户端密钥，并在该客户端下添加代理隧道。
3. 编辑解压目录中的 `conf/config.properties`，填入服务端地址和客户端密钥。

```properties
client.key=请填写服务端为此客户端设置的密钥
server.host=你的服务端域名或公网IP
server.port=4900
server.udp.port=14900
ssl.enable=false
```

| 配置项 | 含义 |
| --- | --- |
| `client.key` | 与服务端管理界面配置的客户端密钥一致 |
| `server.host` | 客户端能访问的服务端域名或 IP |
| `server.port` | 客户端 TCP 控制端口，服务端 Docker 示例映射为 `4900/tcp` |
| `server.udp.port` | UDP 数据通道端口，服务端 Docker 示例映射为 `14900/udp` |
| `ssl.enable` | 服务端启用 TLS 时设为 `true`，同时将 `server.port` 设置为服务端 TLS 端口，并配置对应的 `ssl.jksPath` 和 `ssl.keyStorePassword` |

示例中的隧道目标地址由客户端访问。如果目标服务和客户端运行在同一台机器上，可以在服务端管理界面填写 `127.0.0.1:8080`。

## 启动

在终端进入解压后的 `proxy-client-0.1` 目录，再按系统执行对应命令。

Linux：

```bash
java -Dapp.home=. -Djava.net.preferIPv4Stack=true -cp "conf:lib/*" \
  org.fengfei.lanproxy.client.ProxyClientContainer
```

Windows PowerShell：

```powershell
java "-Dapp.home=." "-Djava.net.preferIPv4Stack=true" -cp "conf;lib/*" org.fengfei.lanproxy.client.ProxyClientContainer
```

启动后，在服务端管理界面确认客户端在线，并查看对应隧道的监听状态。排查 UDP 隧道时，确认客户端能访问服务端的 UDP 数据通道，并确认公网 UDP 隧道端口已映射。

## 从源码构建

在仓库根目录使用 JDK 8 执行 `mvn package`，构建产物位于 `distribution/proxy-client-0.1/`。
