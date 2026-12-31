#!/usr/bin/env bash
# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0
#
# Follows docs/deploy/kubernetes.md in a cluster of its own, and disturbs the nodes there. The
# argument is the copy of the repository with the packages and the image.

set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$directory/../../.." && pwd)
# shellcheck source=scripts/lib.sh
source "$root/scripts/lib.sh"
copy=$1
version=$(sed -n 's/^  <version>\(.*\)<\/version>/\1/p' "$copy/pom.xml" | head -n 1)
work=$(mktemp -d "${TMPDIR:-/tmp}/delaymesh-kubernetes.XXXXXX")
cluster=dm-acceptance-16-$$
# shellcheck source=acceptance/m4-release/16-packaging/limited.sh
source "$directory/limited.sh"
# The configuration of the user is neither read nor changed.
export KUBECONFIG=$work/kubeconfig
# shellcheck disable=SC2329 # used by the trap
clean() {
  kind delete cluster --name "$cluster" > /dev/null 2>&1 || true
  rm -rf "$work"
}
trap clean EXIT
fail() {
  [[ ! -e $KUBECONFIG ]] || kubectl --namespace delaymesh get pods -o wide >&2 || true
  die "$EXIT_FAILED" "$*"
}
in_namespace() { kubectl --namespace delaymesh "$@"; }

printf '==> manifests\n'
kubectl kustomize "$copy/deploy/k8s/base" > "$work/base.yaml" || fail 'deploy/k8s/base cannot be rendered'
kubectl kustomize "$copy/deploy/k8s/overlays/example" > "$work/example.yaml" || fail 'The example cannot be rendered'
grep -q '^kind: Secret' "$work"/*.yaml && fail 'The manifests contain a Secret'
grep -qE 'DELAYMESH_(REDIS_NODES|ETCD_ENDPOINTS)' "$work/base.yaml" && fail 'The base contains addresses'
yq -o=json -I=0 '.' "$work/example.yaml" > "$work/example.json"
node - "$work/example.json" << 'END' || fail 'The manifests are not as specified'
const items = require('fs').readFileSync(process.argv[2], 'utf8').trim().split('\n').map((l) => JSON.parse(l));
const problems = [];
const check = (condition, problem) => condition || problems.push(problem);
const of = (kind) => items.filter((i) => i.kind === kind);
const [set] = of('StatefulSet');
const pod = set.spec.template.spec;
const [c] = pod.containers;
const labels = set.spec.template.metadata.labels;
const selects = (selector) => Object.keys(selector ?? {}).length > 0 && Object.entries(selector).every(([k, v]) => labels[k] === v);
check(set.spec.replicas === 3, 'replicas');
check(set.spec.podManagementPolicy === 'Parallel', 'podManagementPolicy');
check(set.spec.minReadySeconds === 10, 'minReadySeconds');
check(pod.terminationGracePeriodSeconds === 60, 'terminationGracePeriodSeconds');
check(pod.enableServiceLinks === false, 'enableServiceLinks');
check(pod.automountServiceAccountToken === false, 'automountServiceAccountToken');
check(pod.affinity?.podAntiAffinity, 'podAntiAffinity');
check(c.readinessProbe?.httpGet?.path === '/ready' && c.readinessProbe.periodSeconds === 2 && c.readinessProbe.failureThreshold === 2, 'readinessProbe');
check(c.livenessProbe?.httpGet?.path === '/health' && c.livenessProbe.periodSeconds === 10 && c.livenessProbe.timeoutSeconds === 5 && c.livenessProbe.failureThreshold === 6, 'livenessProbe');
check(c.startupProbe?.httpGet?.path === '/health' && c.startupProbe.periodSeconds * c.startupProbe.failureThreshold === 60, 'startupProbe');
check(c.resources?.limits?.memory === '2Gi' && c.resources.requests?.memory === '2Gi' && !c.resources.limits.cpu, 'resources');
check(c.securityContext?.readOnlyRootFilesystem === true, 'readOnlyRootFilesystem');
const services = of('Service');
const headless = services.filter((s) => s.spec.clusterIP === 'None');
check(services.length === 3 && headless.length === 1, 'There have to be one headless and two other Services');
check(headless[0]?.spec.publishNotReadyAddresses === true, 'publishNotReadyAddresses');
check(set.spec.serviceName === headless[0]?.metadata.name, 'serviceName');
services.forEach((s) => check(selects(s.spec.selector), `The Service ${s.metadata.name} selects other Pods`));
const [budget] = of('PodDisruptionBudget');
check(budget?.spec.maxUnavailable === 1 && selects(budget.spec.selector?.matchLabels), 'PodDisruptionBudget');
const [policy] = of('NetworkPolicy');
check(policy && selects(policy.spec.podSelector.matchLabels), 'The NetworkPolicy selects other Pods');
// The example has to say which namespaces.
const portOf = (p) => typeof p === 'number' ? p : c.ports.find((q) => q.name === p)?.containerPort;
const sources = (port) => (policy?.spec.ingress ?? []).filter((rule) => !rule.ports || rule.ports.some((p) => portOf(p.port) === port))
  .flatMap((rule) => rule.from ?? ['everybody']);
check(sources(9080).length > 0 && sources(9080).every((from) => !from.namespaceSelector && selects(from.podSelector?.matchLabels)), 'The gRPC port is open for others than the nodes');
check(sources(8081).length > 0 && sources(8081).every((from) => Object.keys(from.namespaceSelector?.matchLabels ?? {}).length > 0), 'The management port is open for others than some namespaces');
check(String(c.resources?.requests?.cpu) === '1', 'requests.cpu');
check(sources(8080).includes('everybody'), 'The business port is not open for everybody');
check(!pod.affinity?.podAntiAffinity?.requiredDuringSchedulingIgnoredDuringExecution, 'The anti-affinity has to be a preference');
check(['configMapRef', 'secretRef'].every((ref) => c.envFrom?.some((e) => e[ref])), 'envFrom');
problems.forEach((p) => console.error(`Wrong or missing: ${p}`));
process.exit(problems.length ? 1 : 0);
END

printf '==> cluster\n'
kind create cluster --name "$cluster" --wait 120s > "$work/kind.log" 2>&1 || {
  tail -n 30 "$work/kind.log"
  die "$EXIT_ENVIRONMENT" 'kind cannot create a cluster'
}
kind load docker-image "delaymesh-server:$version" --name "$cluster" > "$work/kind.log" 2>&1 || {
  tail -n 30 "$work/kind.log"
  die "$EXIT_ENVIRONMENT" 'kind cannot load the image'
}
for image in redis:8.12.2 quay.io/coreos/etcd:v3.7.5 nginx:1.29.4-alpine; do
  # If this does not work, the cluster gets the image from its registry.
  kind load docker-image "$image" --name "$cluster" > /dev/null 2>&1 || true
done
# Redis, ETCD and a receiver, at the addresses that the document uses.
kubectl create namespace dependencies > /dev/null
kubectl --namespace dependencies apply -f - > /dev/null << 'END'
apiVersion: v1
kind: Pod
metadata: {name: redis, labels: {app: redis}}
spec: {containers: [{name: redis, image: "redis:8.12.2"}]}
---
apiVersion: v1
kind: Pod
metadata: {name: etcd, labels: {app: etcd}}
spec:
  containers:
    - name: etcd
      image: quay.io/coreos/etcd:v3.7.5
      command: [etcd, --listen-client-urls, "http://0.0.0.0:2379", --advertise-client-urls, "http://etcd.example.internal:2379"]
---
apiVersion: v1
kind: ConfigMap
metadata: {name: receiver}
data:
  default.conf: |
    log_format received '$http_x_delaymesh_message_id';
    server { listen 80; access_log /tmp/received received; location / { return 200; } }
---
apiVersion: v1
kind: Pod
metadata: {name: receiver, labels: {app: receiver}}
spec:
  containers:
    - {name: receiver, image: "nginx:1.29.4-alpine", volumeMounts: [{name: configuration, mountPath: /etc/nginx/conf.d}]}
  volumes: [{name: configuration, configMap: {name: receiver}}]
---
apiVersion: v1
kind: Service
metadata: {name: redis}
spec: {selector: {app: redis}, ports: [{port: 6379}]}
---
apiVersion: v1
kind: Service
metadata: {name: etcd}
spec: {selector: {app: etcd}, ports: [{port: 2379}]}
---
apiVersion: v1
kind: Service
metadata: {name: receiver}
spec: {selector: {app: receiver}, ports: [{port: 80}]}
END
kubectl --namespace dependencies wait --for=condition=Ready pod --all --timeout 180s > /dev/null ||
  die "$EXIT_ENVIRONMENT" 'Redis, ETCD or Nginx does not start in the cluster'
kubectl --namespace kube-system get configmap coredns -o json |
  sed 's/ready\\n/ready\\n    rewrite name regex (redis|etcd|receiver)\\\\.example\\\\.internal {1}.dependencies.svc.cluster.local answer auto\\n/' |
  kubectl apply -f - > /dev/null 2>&1 || die "$EXIT_ENVIRONMENT" 'CoreDNS cannot be configured'
kubectl --namespace kube-system rollout restart deployment/coredns > /dev/null &&
  kubectl --namespace kube-system rollout status deployment/coredns --timeout 120s > /dev/null ||
  die "$EXIT_ENVIRONMENT" 'CoreDNS does not start again'
# within <seconds> <command>...: waits until the command succeeds.
within() {
  local end=$((SECONDS + $1))
  shift
  until "$@" > /dev/null 2>&1; do
    ((SECONDS < end)) || return 1
    sleep 0.5
  done
}
nodes=(pod/delaymesh-0 pod/delaymesh-1 pod/delaymesh-2)
in_receiver() { kubectl --namespace dependencies exec -i receiver -- "$@"; }
within 30 in_receiver nslookup redis.example.internal || die "$EXIT_ENVIRONMENT" 'The addresses of the document cannot be resolved in the cluster'

printf '==> docs/deploy/kubernetes.md\n'
node "$directory/docs.mjs" commands "$copy" kubernetes > "$work/kubernetes.sh"
[[ -s $work/kubernetes.sh ]] || fail 'docs/deploy/kubernetes.md has no commands'
(cd "$copy" && limited 600 bash -euo pipefail "$work/kubernetes.sh" < /dev/null) > "$work/kubernetes.log" 2>&1 || {
  tail -n 40 "$work/kubernetes.log"
  in_namespace logs delaymesh-0 --tail 5 || true
  fail 'The commands in docs/deploy/kubernetes.md fail'
}
grep -q '"status":"delivered"' "$work/kubernetes.log" || {
  tail -n 40 "$work/kubernetes.log"
  fail 'The commands in docs/deploy/kubernetes.md do not deliver a message'
}
grep -qi 'would violate PodSecurity' "$work/kubernetes.log" && fail 'The manifests violate the Pod security standard'
[[ $(kubectl get namespace delaymesh -o jsonpath='{.metadata.labels.pod-security\.kubernetes\.io/enforce}') == restricted ]] ||
  fail 'The namespace of the document does not enforce the standard "restricted"'
kubectl apply --dry-run=server --kustomize "$copy/deploy/k8s/overlays/example" > /dev/null || fail 'The server refuses the manifests'
[[ $(in_namespace get statefulset delaymesh -o jsonpath='{.status.readyReplicas}') == 3 ]] || fail 'There are not three nodes that are ready'

# The receiver has a private address, so it has to be allowed.
mkdir "$copy/deploy/k8s/overlays/acceptance"
cat > "$copy/deploy/k8s/overlays/acceptance/kustomization.yaml" << 'END'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: delaymesh
resources: [../example]
configMapGenerator:
  - name: delaymesh
    behavior: merge
    literals: [DELAYMESH_SINK_HTTP_ALLOWED_HOSTS=receiver.example.internal]
END
kubectl apply --kustomize "$copy/deploy/k8s/overlays/acceptance" > /dev/null || fail 'A changed setting cannot be applied'
in_namespace rollout status statefulset/delaymesh --timeout 240s > /dev/null || fail 'The rolling update does not end'

token() { in_namespace get secret delaymesh -o "jsonpath={.data.$1}" | base64 -d; }
business=delaymesh
management=delaymesh-management
kubectl label namespace dependencies delaymesh.com/management=true > /dev/null
# Prints the ID of every message that has been accepted.
cat > "$work/submit.sh" << 'END'
end=$(($(date +%s) + $1))
while [ "$(date +%s)" -lt "$end" ]; do
  id=$(curl -s -m 5 -H "Authorization: Bearer $3" -H 'Content-Type: application/json' "http://$2.delaymesh.svc:8080/api/v1/messages" \
    -d '{"delay_seconds":5,"sink_type":"http","sink_config":{"url":"http://receiver.example.internal/"},"payload":"eA=="}' |
    sed -n 's/.*"message_id":"\([^"]*\)".*/\1/p')
  [ -z "$id" ] || echo "$id"
done
END
all_received() {
  in_receiver cat /tmp/received | sort > "$work/received"
  [[ -z $(comm -23 "$work/sorted" <(uniq "$work/received")) ]]
}
# under_load <seconds> <command>...: disturbs the nodes while messages are submitted, for at least the given time. Everything has to arrive once.
under_load() {
  local seconds=$1 submitter disturbed
  shift
  in_receiver sh -s "$seconds" "$business" "$(token DELAYMESH_API_TOKENS)" < "$work/submit.sh" > "$work/accepted" &
  submitter=$!
  sleep 10
  "$@"
  disturbed=$SECONDS
  kill -0 "$submitter" 2> /dev/null || fail "The disturbance took longer than the $seconds seconds with messages"
  wait "$submitter"
  in_namespace rollout status statefulset/delaymesh --timeout 120s > /dev/null || fail 'The nodes do not become ready again'
  sort "$work/accepted" > "$work/sorted"
  # Reconciliation finds a message that an index has missed only after more than a minute.
  within 90 all_received || true
  [[ $(wc -l < "$work/sorted") -gt 100 ]] || fail "Only $(wc -l < "$work/sorted") messages have been accepted"
  [[ -z $(comm -23 "$work/sorted" <(uniq "$work/received")) ]] ||
    fail "$(comm -23 "$work/sorted" <(uniq "$work/received") | wc -l) messages have not been delivered"
  # A delivery whose result has been lost is only repeated when its lease has expired and
  # reconciliation has found the message. Both can take a minute.
  ((SECONDS - disturbed >= 140)) || sleep $((140 - SECONDS + disturbed))
  in_receiver cat /tmp/received | sort > "$work/received" || fail 'The receiver cannot be read'
  [[ -z $(uniq -d "$work/received") ]] || fail "$(uniq -d "$work/received" | wc -l) messages have been delivered twice"
}

printf '==> deleting a Pod while messages are submitted\n'
delete_a_leader() {
  local leader begin=$SECONDS
  leader=$(in_receiver curl -fsS -m 10 -H "Authorization: Bearer $(token DELAYMESH_ADMIN_TOKENS)" "http://$management.delaymesh.svc:8081/admin/v1/cluster" |
    node -e 'let s="";process.stdin.on("data",(d)=>s+=d).on("end",()=>console.log(JSON.parse(s).nodes.find((n)=>n.leaders>0).node_id))') || fail 'No node leads a time wheel'
  in_namespace delete pod "$leader" > /dev/null
  ((SECONDS - begin < 60)) || fail "The Pod needed $((SECONDS - begin)) seconds to end"
}
under_load 60 delete_a_leader

printf '==> replacing all Pods while messages are submitted\n'
uids() { in_namespace get "${nodes[@]}" -o jsonpath='{range .items[*]}{.metadata.uid}{"\n"}{end}' | sort; }
replace_all() {
  uids > "$work/uids"
  in_namespace rollout restart statefulset/delaymesh > /dev/null
  in_namespace rollout status statefulset/delaymesh --timeout 230s > /dev/null || fail 'The rolling update does not end'
  uids > "$work/new-uids"
  [[ $(wc -l < "$work/new-uids") -eq 3 && -z $(comm -12 "$work/uids" "$work/new-uids") ]] || fail 'The rolling update has not replaced all Pods'
}
under_load 240 replace_all

printf '==> two minutes without Redis\n'
restarts() { in_namespace get "${nodes[@]}" -o jsonpath='{range .items[*]}{.metadata.uid}:{.status.containerStatuses[0].restartCount} {end}'; }
before=$(restarts)
kubectl --namespace dependencies patch service redis -p '{"spec":{"selector":{"app":"nobody"}}}' > /dev/null
# Connections that exist already have to end, too.
# Nobody may connect again before the change has reached the network of the cluster.
redis_is_away() { in_receiver sh -c '! nc -z -w 1 redis.example.internal 6379'; }
within 30 redis_is_away || die "$EXIT_ENVIRONMENT" 'Redis cannot be cut off'
kubectl --namespace dependencies exec redis -- redis-cli CLIENT KILL TYPE normal > /dev/null
in_namespace wait --for=condition=Ready=false "${nodes[@]}" --timeout 30s > /dev/null || fail 'Without Redis, the Pods stay ready'
sleep 120
[[ $(restarts) == "$before" ]] || fail 'Without Redis, Pods have been restarted'
kubectl --namespace dependencies patch service redis -p '{"spec":{"selector":{"app":"redis"}}}' > /dev/null
in_namespace wait --for=condition=Ready "${nodes[@]}" --timeout 60s > /dev/null || fail 'The Pods do not become ready again'
[[ $(restarts) == "$before" ]] || fail 'After Redis has come back, Pods have been restarted'

printf '==> without the settings that are required\n'
# There is not enough room for six nodes.
kubectl delete namespace delaymesh --timeout 120s > /dev/null || fail 'The namespace cannot be removed'
kubectl create namespace incomplete > /dev/null
kubectl --namespace incomplete create configmap delaymesh > /dev/null
kubectl --namespace incomplete create secret generic delaymesh > /dev/null
kubectl kustomize "$copy/deploy/k8s/base" | sed "s#image: delaymesh-server\$#image: delaymesh-server:$version#" |
  kubectl --namespace incomplete apply -f - > /dev/null
state() { kubectl --namespace incomplete get pod delaymesh-0 -o "jsonpath={.status.containerStatuses[0]$1}"; }
has_ended() { [[ -n $(state .lastState.terminated.exitCode)$(state .state.terminated.exitCode) ]]; }
within 60 has_ended || fail 'A Pod without settings does not end'
[[ $(state .lastState.terminated.exitCode)$(state .state.terminated.exitCode) =~ ^(1|11)$ ]] || fail 'A Pod without settings ends with another exit code than 1'
# The container may just have been started again, and has not logged anything yet then.
names_both() {
  kubectl --namespace incomplete logs delaymesh-0 "$@" > "$work/incomplete.log" 2>&1
  grep -q 'DELAYMESH_ETCD_ENDPOINTS is required' "$work/incomplete.log" && grep -q 'DELAYMESH_REDIS_NODES is required' "$work/incomplete.log"
}
names_one_of() { names_both || names_both --previous; }
within 30 names_one_of ||
  fail 'A Pod without settings does not name those that are missing'
