# Leader 频繁切换

[English](leader-changes.md) | 简体中文

每个时间轮有一个 Leader，由这个节点投递其中的消息。节点超过 6 秒没有向 ETCD 续约时，其他节点会接管它的时间轮。故障后切换一次是正常的；反复切换说明节点、ETCD 或网络不稳定。

## 现象和告警

- 触发告警 `DelayMeshFrequentFailovers`：10 分钟内有超过 5 个时间轮因节点故障而更换 Leader。如果一个节点有超过 5 个时间轮，它故障一次也会触发。
- 在管理台中，时间轮的 Leader 不断变化，或者节点消失后又出现。
- 提交有时返回 503 和 `LEADER_UNAVAILABLE`。
- 日志中有事件 `timewheel.lost`、`timewheel.fenced` 和 `timewheel.acquired`。

节点启动或停止之后，以及升级期间，发生切换是正常的，几分钟后就会结束。

## 影响

- 每次故障时，相关时间轮的消息最多迟到约 10 秒。
- 正在进行的投递会重复，目标收到的重复消息增多。
- 消息不会丢失。

## 怎样确认

每次更换 Leader，时间轮的 `epoch` 都会增大，在任何节点上都能看到。以下命令最多观察 90 秒，发现第一次变化就结束：

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
leaders() {
  admin /timewheels | jq -r '.items[] | "time wheel \(.tw_id): epoch \(.epoch), Leader \(.leader // "none")"' | sort
}
before=$(leaders) || before=
after=$before
failed=
deadline=$((SECONDS + 90))
while [ -n "$before" ] && [ "$before" = "$after" ] && [ "$SECONDS" -lt "$deadline" ]; do
  sleep 5
  now=$(leaders) || now=
  if [ -z "$now" ]; then failed=yes; else after=$now; fi
done
diff <(echo "$before") <(echo "$after") || true
if [ "$before" != "$after" ]; then result=true
elif [ -z "$before" ] || [ -n "$failed" ]; then result=unknown
else result=false; fi
echo "$result"
[ "$result" = true ]
```

`true`：有时间轮更换了 Leader，或 `epoch` 增大了。`<` 开头的行是之前的状态，`>` 开头的行是之后的状态。从中消失的节点就是要检查的节点。如果只看到一次变化，请几分钟后再执行一次，确认切换仍在继续。

`unknown`：没有看到变化，但至少有一个请求失败。请检查地址和 Token，或换一个节点再试。

切换的次数和原因只由 Controller（其中一个节点）记录。它的日志中也有每次切换前后的节点和原因。在 Prometheus 中请查询所有节点：

```promql
sum by (reason) (increase(delaymesh_leader_failover_total[10m]))
```

`failover` 表示原来的节点发生了故障；`planned` 是节点停止或负载均衡时的主动交接。

## 处理步骤

**不要这样做：**

- 不要抱着试试看的想法逐个重启节点，每次重启都会再引起切换。
- 集群稳定之前，不要减少时间轮，也不要增加节点，两者都会引起更多切换。

**1. 找到有问题的节点。** `started` 说明节点是否重启过，`leads` 说明它是否失去了时间轮：

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq -r '"connected: \(.connected), Controller: \(.controller)",
    (.nodes[] | "\(.node_id)  \(.status)  started \(.started_at / 1000 | floor | todate)  leads \(.leaders)")'
```

**2. 如果节点重启过**，说明它的进程自行退出或被终止。查看它最后的日志，以及 systemd 或 Kubernetes 中的退出原因。常见的原因是内存不足：调大容器的内存上限，或用 `JAVA_OPTS` 减小堆内存。

**3. 如果节点一直在运行**，说明它有超过 6 秒无法访问 ETCD。把 `DELAYMESH_ADMIN_URL` 设为这个节点的地址，检查它本身：

```bash
curl -fsS "$DELAYMESH_ADMIN_URL/metrics" |
  awk '/^jvm_gc_pause_seconds_(max|sum|count)[{ ]/ || (/^delaymesh_dependency_requests_total[{]/ && /dependency="etcd"/) || /^delaymesh_etcd_connected[{ ]/'
```

| 原因 | 表现 | 处理 |
|---|---|---|
| GC 停顿过长 | `jvm_gc_pause_seconds_max` 达到几秒 | 增加节点内存，并调大堆内存 |
| CPU 不足 | CPU 用满，或容器被限流 | 调大上限，或迁走其他程序 |
| 机器被暂停 | 日志中有几秒的空白 | 检查是否发生了虚拟机迁移或内存交换 |
| ETCD 很慢 | 多个节点都受影响，`failure` 的数字在增长 | 检查 ETCD 的磁盘延迟，见 [ETCD 不可用](etcd-unavailable.zh-CN.md) |
| 网络不稳定 | 只有某台机器或某个可用区的节点受影响 | 检查它们与 ETCD 之间的网络 |

**4. 如果找不到原因，而且总是同一个节点**，在其他节点能承担它的负载时，停止这个节点。它会先交接自己的时间轮，集群随之稳定，然后再查找原因。

## 怎样确认已经恢复

以下命令观察集群 90 秒，发现变化时提前结束：

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
leaders() {
  admin /timewheels | jq -r '.items[] | "time wheel \(.tw_id): epoch \(.epoch), Leader \(.leader // "none"), \(.status)"' | sort
}
before=$(leaders) || before=
after=$before
failed=
deadline=$((SECONDS + 90))
while [ -n "$before" ] && [ "$before" = "$after" ] && [ "$SECONDS" -lt "$deadline" ]; do
  sleep 5
  now=$(leaders) || now=
  if [ -z "$now" ]; then failed=yes; break; else after=$now; fi
done
diff <(echo "$before") <(echo "$after") || true
cluster=$(admin /cluster | jq '.connected and all(.nodes[]; .status == "ready")') || cluster=
echo "connected, and all nodes ready: ${cluster:-unknown}"
if [ "$before" != "$after" ] || [ "$cluster" = false ]; then result=false
elif [ -z "$before" ] || [ -n "$failed" ] || [ -z "$cluster" ]; then result=unknown
elif printf '%s' "$before" | grep -q 'Leader none'; then result=false
else result=true; fi
echo "$result"
[ "$result" = true ]
```

`true`：Leader 没有变化，每个时间轮都有 Leader，所有已注册的节点都已就绪。请核对节点数量是否与预期一致。

`unknown`：**这不代表已经恢复。** 有请求失败。

节点恢复后，集群会先等待 30 秒，再把时间轮分给它，每次两个。在此之前结果为 `false`，请在几分钟内重复执行。

## 预防

- 为节点提供足够的内存和 CPU，不要使用内存交换。
- ETCD 使用低延迟的磁盘，并靠近节点部署。
- 停止节点时留出 60 秒，让它能交接时间轮，见[运维](../deploy/operations.zh-CN.md)。
- 为节点重启设置告警。
