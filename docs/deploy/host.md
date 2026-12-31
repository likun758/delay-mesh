# Deploy on hosts

English | [简体中文](host.zh-CN.md)

Install a node of DelayMesh from its package, and let systemd run it. Repeat this on every host; three nodes are recommended.

## Prepare

- Linux with a Java runtime, version 21 or newer. macOS works as well, but the commands below are for Linux.
- Redis and ETCD that all nodes can reach. Read [what they have to provide](requirements.md) first: wrong settings of Redis can lose messages.
- The files of the release in the current directory: `delaymesh-server-1.0.0-SNAPSHOT.tgz`, `SHA256SUMS`, and `delaymesh-admin-web-1.0.0-SNAPSHOT.tgz` for the admin console.

Run the commands as `root`. **They are only for the first installation on a host**, and each one is only run once. If DelayMesh is already installed, [upgrade it](operations.md) instead.

## Install

Check that the files are complete:

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

Unpack the package, and create a user for DelayMesh that cannot log in:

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

The files belong to `root`, so the node cannot change its own program.

## Configure

Add the settings to `conf/application.yml`. Replace the addresses with your own. The two tokens are random; use the same ones on all nodes, so copy them from the first host to the others.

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

The file contains secrets, so the first two commands let only `root` and the node read it. The last two settings are the only targets that messages can be sent to, see [Security](security.md). Environment variables with the same names take precedence over the file. [Configuration](configuration.md) explains all settings.

Every node tells the others the name of its host. If they cannot resolve this name, set `DELAYMESH_ADVERTISED_HOST` to an address that they can reach.

## Start for the first time

Start the node in the background to see whether the settings are right. Only this way needs the directories `run` and `logs`:

```bash
install -d -o delaymesh -g delaymesh /opt/delaymesh/run /opt/delaymesh/logs
runuser -u delaymesh -- /opt/delaymesh/bin/delaymesh start
runuser -u delaymesh -- /opt/delaymesh/bin/delaymesh status
```

`Ready, process <PID>` means that the node accepts requests. If it does not become ready, the command shows the end of `/opt/delaymesh/logs/delaymesh.log`.

Submit a message to a target of your own, and find it again with the `message_id` of the answer:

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

| Command | What it does |
|---|---|
| `delaymesh run` | Runs in the foreground and logs to the standard output. For systemd and containers |
| `delaymesh start` | Runs in the background. Returns 0 when the node is ready, and 1 if it has ended, is not ready after 60 seconds, or was running already. **A node that is not ready keeps running**: it may be waiting for ETCD |
| `delaymesh stop` | Asks the node to end and waits up to 60 seconds. Returns 0 when it has ended or was not running, otherwise 1. Never kills it |
| `delaymesh status` | Returns 0 if the node is ready, 1 if it runs but is not ready, and 3 if it does not run |

`stop` and `status` only know a node that was started with `start`. `start` does not restart a node that has failed, and its log file grows without limit. Use systemd for everything that runs for longer.

## Run with systemd

First stop the node that you have started:

```console
runuser -u delaymesh -- /opt/delaymesh/bin/delaymesh stop
```

Write this to `/etc/systemd/system/delaymesh.service`:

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

Then start it, and look at its state and its log:

```console
systemctl daemon-reload
systemctl enable --now delaymesh
systemctl status delaymesh
journalctl --unit delaymesh --output cat --follow
```

The JVM uses up to 60 % of the memory of the host for its heap. If other programs run there, set a limit with `JAVA_OPTS`, which replaces this default.

Always stop a node with `systemctl stop` or `delaymesh stop`, not with `kill -9`: a node that is killed cannot hand over its time wheels. No message is lost then, but deliveries are late by up to 10 seconds, and those that were running are repeated.

### Several nodes on one host

This is only useful for tests. Unpack the package into a directory of its own for each node, and give each one another ID and other ports:

```yaml
DELAYMESH_NODE_ID: "node-2"
DELAYMESH_HTTP_PORT: "18080"
DELAYMESH_MANAGEMENT_PORT: "18081"
DELAYMESH_GRPC_PORT: "19080"
```

## Install the admin console

The console is a static web page. The package contains an example of a configuration for Nginx, which also passes requests for `/admin/v1` on to a node. On a host with Nginx whose configuration includes `/etc/nginx/conf.d/*.conf`, this serves the console on port 8088:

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

- Every node shows the whole cluster, so a single one is enough for the console.
- The console asks for one of the tokens in `DELAYMESH_ADMIN_TOKENS`. The example uses HTTP without encryption: add a certificate, or only open it for a network that you trust.
- `config.js` contains the address of the admin API, if it is not the one of the page. The page's address has to be in `DELAYMESH_ADMIN_CORS_ORIGINS` then.

## Add a plugin

Put the JARs of a plugin into a directory of its own below `plugins`, on **all** nodes, and restart them one after the other:

```console
install -d -m 755 /opt/delaymesh/plugins/example
install -m 644 example-sink.jar /opt/delaymesh/plugins/example/
systemctl restart delaymesh
```

How to write one is described in [Plugins](../guide/plugins.md). Settings for it are called `DELAYMESH_SINK_<TYPE>_<NAME>`. A plugin has all permissions of the node, so only install those that you trust. If a directory below `plugins` contains no plugin, the node does not start.

For upgrades and for adding or removing nodes, see [Operations](operations.md).
