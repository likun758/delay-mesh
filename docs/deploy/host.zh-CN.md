# 主机部署

[English](host.md) | 简体中文

用安装包安装一个 DelayMesh 节点，并由 systemd 运行。在每台主机上重复这些步骤，建议部署三个节点。

## 准备

- 装有 Java 运行环境的 Linux，版本 21 或更高。macOS 也可以运行，但下面的命令针对 Linux。
- 所有节点都能访问的 Redis 和 ETCD。请先阅读[对它们的要求](requirements.zh-CN.md)：Redis 配置错误会丢失消息。
- 当前目录中有发布的文件：`delaymesh-server-1.0.0-SNAPSHOT.tgz` 和 `SHA256SUMS`；需要管理台时，还有 `delaymesh-admin-web-1.0.0-SNAPSHOT.tgz`。

以 `root` 用户执行命令。**它们只用于在主机上首次安装**，每条只执行一次。已经安装了 DelayMesh 时，请改为[升级](operations.zh-CN.md)。

## 安装

检查文件是否完整：

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

解压安装包，并为 DelayMesh 创建一个不能登录的用户：

```bash
if [ -e /opt/delaymesh ] || [ -e /opt/delaymesh-server-1.0.0-SNAPSHOT ]; then
  echo 'DelayMesh is already installed in /opt' >&2
  false
else
  tar -xzf delaymesh-server-1.0.0-SNAPSHOT.tgz -C /opt
  ln -s delaymesh-server-1.0.0-SNAPSHOT /opt/delaymesh
  useradd --system --user-group --no-create-home --shell /usr/sbin/nologin delaymesh
fi
```

文件属于 `root`，因此节点不能修改自己的程序。

## 配置

把配置写入 `conf/application.yml`，地址换成实际的地址。两个 Token 是随机生成的；所有节点必须相同，因此其他主机应从第一台复制。

```bash
chown root:delaymesh /opt/delaymesh/conf/application.yml
chmod 640 /opt/delaymesh/conf/application.yml
cat >> /opt/delaymesh/conf/application.yml << END

DELAYMESH_REDIS_NODES: "redis.example.internal:6379"
DELAYMESH_ETCD_ENDPOINTS: "http://etcd.example.internal:2379"
DELAYMESH_API_TOKENS: "$(head -c 32 /dev/urandom | base64)"
DELAYMESH_ADMIN_TOKENS: "$(head -c 32 /dev/urandom | base64)"
DELAYMESH_SINK_HTTP_ALLOWED_HOSTS: "orders.example.internal"
DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP: "kafka.example.internal:9092"
END
```

文件中有敏感内容，因此前两条命令先限制只有 `root` 和节点可以读取。最后两项配置是允许投递的全部目标，见[安全](security.zh-CN.md)。同名的环境变量优先于这个文件。全部配置项见[配置](configuration.zh-CN.md)。

每个节点把自己的主机名告诉其他节点。如果其他节点不能解析这个名称，请把 `DELAYMESH_ADVERTISED_HOST` 设为它们能访问的地址。

## 首次启动

先在后台启动节点，确认配置是否正确。只有这种方式需要 `run` 和 `logs` 目录：

```bash
install -d -o delaymesh -g delaymesh /opt/delaymesh/run /opt/delaymesh/logs
runuser -u delaymesh -- /opt/delaymesh/bin/delaymesh start
runuser -u delaymesh -- /opt/delaymesh/bin/delaymesh status
```

显示 `Ready, process <PID>` 表示节点已经可以接收请求。没有就绪时，命令会显示 `/opt/delaymesh/logs/delaymesh.log` 的最后几行。

向自己的目标提交一条消息，再用返回的 `message_id` 查询：

```console
token=$(sed -n 's/^DELAYMESH_API_TOKENS: "\(.*\)"$/\1/p' /opt/delaymesh/conf/application.yml)
curl -fsS http://127.0.0.1:8080/api/v1/messages \
  -H "Authorization: Bearer $token" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 5,
    "sink_type": "http",
    "sink_config": {"url": "http://orders.example.internal/callbacks"},
    "payload": "SGVsbG8sIERlbGF5TWVzaCE="
  }'
curl -fsS -H "Authorization: Bearer $token" http://127.0.0.1:8080/api/v1/messages/<message_id>
```

| 命令 | 作用 |
|---|---|
| `delaymesh run` | 在前台运行，日志输出到标准输出。用于 systemd 和容器 |
| `delaymesh start` | 在后台运行。节点就绪后返回 0；进程已结束、60 秒后仍未就绪，或者之前已经在运行时，返回 1。**未就绪的节点会继续运行**：它可能在等待 ETCD |
| `delaymesh stop` | 通知节点退出，最多等待 60 秒。已经退出或没有运行时返回 0，否则返回 1。不会强制终止 |
| `delaymesh status` | 节点就绪时返回 0，运行但未就绪时返回 1，没有运行时返回 3 |

`stop` 和 `status` 只能识别用 `start` 启动的节点。`start` 不会重启发生故障的节点，它的日志文件也会一直增长。需要长期运行时，请使用 systemd。

## 用 systemd 运行

先停止刚才启动的节点：

```console
runuser -u delaymesh -- /opt/delaymesh/bin/delaymesh stop
```

把以下内容写入 `/etc/systemd/system/delaymesh.service`：

```ini
[Unit]
Description=DelayMesh
Wants=network-online.target
After=network-online.target

[Service]
User=delaymesh
Group=delaymesh
ExecStart=/opt/delaymesh/bin/delaymesh run
Restart=on-failure
RestartSec=5
# Java ends with this status after SIGTERM.
SuccessExitStatus=143
# The node hands over its time wheels and finishes its deliveries first.
TimeoutStopSec=60
LimitNOFILE=65536
NoNewPrivileges=true
PrivateTmp=true
ProtectHome=true
ProtectSystem=strict
# If java is not in the PATH of systemd, or to limit the memory:
#Environment=JAVA_HOME=/usr/lib/jvm/java-21
#Environment=JAVA_OPTS=-Xmx2g

[Install]
WantedBy=multi-user.target
```

然后启动，并查看状态和日志：

```console
systemctl daemon-reload
systemctl enable --now delaymesh
systemctl status delaymesh
journalctl --unit delaymesh --output cat --follow
```

JVM 的堆内存最多使用主机内存的 60%。主机上还有其他程序时，请用 `JAVA_OPTS` 设置上限，它会替换这个默认值。

请始终用 `systemctl stop` 或 `delaymesh stop` 停止节点，不要用 `kill -9`：被强制终止的节点无法交接时间轮。消息不会因此丢失，但投递最多会晚 10 秒，正在进行的投递会重复。

### 在一台主机上运行多个节点

这只适合测试。为每个节点把安装包解压到单独的目录，并设置不同的 ID 和端口：

```yaml
DELAYMESH_NODE_ID: "node-2"
DELAYMESH_HTTP_PORT: "18080"
DELAYMESH_MANAGEMENT_PORT: "18081"
DELAYMESH_GRPC_PORT: "19080"
```

## 安装管理台

管理台是静态网页。安装包中有 Nginx 配置示例，它同时把 `/admin/v1` 的请求转发给节点。在装有 Nginx、并且其配置包含 `/etc/nginx/conf.d/*.conf` 的主机上执行以下命令，管理台的端口为 8088：

```console
install -d -m 755 /usr/share/nginx/delaymesh
tar -xzf delaymesh-admin-web-1.0.0-SNAPSHOT.tgz -C /usr/share/nginx/delaymesh --strip-components 1
sed -e 's#http://delaymesh:8081#http://127.0.0.1:8081#' \
  -e 's#/usr/share/nginx/html#/usr/share/nginx/delaymesh#' \
  -e 's#listen 80;#listen 8088;#' \
  /usr/share/nginx/delaymesh/nginx/default.conf > /etc/nginx/conf.d/delaymesh.conf
nginx -t
systemctl reload nginx
```

- 每个节点都能显示整个集群，因此管理台只需要连接一个节点。
- 管理台会要求输入 `DELAYMESH_ADMIN_TOKENS` 中的一个 Token。示例使用未加密的 HTTP：请配置证书，或只对可信的网络开放。
- 管理 API 与页面的地址不同时，把它的地址写入 `config.js`，并把页面的地址加入 `DELAYMESH_ADMIN_CORS_ORIGINS`。

## 添加插件

在**所有**节点上，把插件的 JAR 放入 `plugins` 下单独的目录，然后逐个重启节点：

```console
install -d -m 755 /opt/delaymesh/plugins/example
install -m 644 example-sink.jar /opt/delaymesh/plugins/example/
systemctl restart delaymesh
```

编写插件的方法见[插件](../guide/plugins.zh-CN.md)。插件的配置项名称为 `DELAYMESH_SINK_<TYPE>_<NAME>`。插件拥有节点的全部权限，只应安装可信的插件。`plugins` 下的目录中没有插件时，节点无法启动。

升级和增减节点见[运维](operations.zh-CN.md)。
