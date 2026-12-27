# InferenceCanary

A controller that rolls out a model-server version in an llm-d InferencePool.
It drives `trafficSplit` of the `disaggregatedset-rollout-screener`, compares
the canary with stable, and promotes or rolls back.

A new version starts with a cold KV cache, so its TTFT is worse even when it is
healthy. The controller judges ITL and errors from the start, and TTFT only
after the canary's cache hit rate has stopped rising.

Alpha. Single-role pools with one EPP replica.

## Requirements

- EPP with `--watch-config-file`, `--allow-experimental-plugins`, and a
  screener that has one entry in `requiredRoles`.
- An EPP that treats pods of one revision with different classes as separate
  groups. Without it, promotion misroutes traffic while pods are relabeled.
- Prometheus that scrapes EPP and the vLLM pods with `namespace` and `pod` labels.
- One Deployment per version. The version label is in the selector and in the
  pod template. The template carries `track: pending`; `track` is not in the
  selector. The controller refuses to start a rollout otherwise.

## Use

```shell
helm upgrade --install llm-d-rollout config/charts/llm-d-rollout -n <namespace> \
  --set prometheusURL=<url> --set 'eppConfigMaps={<epp-configmap>}'
kubectl -n <namespace> apply -f config/samples/inferencecanary.yaml
```

- The controller watches only its own namespace and may edit only the listed
  ConfigMaps.
- `promotion.keepHistory` needs `pruneHistory: true`, which allows deleting
  replaced Deployments.
- For production clusters, set `protectDeployments: true`. It is off by default,
  because it creates a cluster-scoped `ValidatingAdmissionPolicy`, which needs
  Kubernetes 1.30 and the permission to install it. See [Protection](#protection).
- Helm installs the CRD once and never updates it. When it changes, run
  `kubectl apply --server-side --force-conflicts -f config/charts/llm-d-rollout/crds`.

Start a rollout by pointing `spec.canary.deploymentRef` at a new Deployment
with zero replicas. On creation, the only running Deployment in the screener
scope becomes stable; if there are several, the one whose pods carry
`track: stable`.

## How it works

| Phase | What happens |
|---|---|
| `Preparing` | The split pins canary, old, and pending to 0. Canary pods stay pending until EPP has loaded it. |
| `Progressing` | Steps run. `setWeight` finishes when EPP reports a config load after the write and the exact share. |
| `ScalingUp` | The canary grows to `stableReplicas` at its last share. |
| `Switching` | Canary pods become stable, then the previous pods become old. |
| `Draining` | The previous version keeps running for `scaleDownDelay`, then scales to 0. |
| `RollingBack` | The share goes to 0. The canary scales to 0 only after EPP acknowledges. |

Each reconcile carries out the effects of the phase in `status`, then records at
most one decision. The next reconcile acts on it, so a restart at any point
repeats idempotent work and continues.

`ScalingUp` does not wait for the pods it adds to warm up, so they take their part
of all traffic with an empty cache. To avoid that, give the last `setWeight` as
many `canaryReplicas` as `stableReplicas`, followed by `waitFor` and `analyze`. The
event `ColdPodsPromoted` names the pods that served fewer than `minRequests` in the
three windows before the switch.

A cold stable cache makes the canary look better than it is. If a stable pod
starts, or its main container restarts, before `Switching`, the rollout holds
with the `Paused` condition reason `StableDisrupted`. It continues by itself, and
repeats the samples of the current step, once the hit rate of each of those pods:

- has reached a plateau, and
- is at least `stableDisruption.minHitRatePercent`, 80 by default, of the hit rate
  of the stable pods that kept running. If none did, it is compared with stable
  before the disruption.

If that takes longer than `stableDisruption.timeout`, 1h by default, it rolls
back. `spec.paused` stops this timeout too, and has none of its own.

`waitFor: Warm` finishes when the canary's hit rate has reached a plateau and is
at least `waitFor.minHitRatePercent`, 80 by default, of the hit rate of stable. A
lower plateau holds the share with the `Paused` condition reason
`CanaryBelowStableHitRate` until the hit rate rises or `waitFor.timeout` expires.
Set 0 to accept any plateau. Without enough stable traffic to compare with, as at
`setWeight: 100`, a plateau is enough.

`status.rollbackCause`, also the reason of the `Progressing` condition, tells why
a version was rolled back. Every cause rejects the version, except two:

- `StableWarmUpFailed`: stable pods stayed cold, which says nothing about the
  canary. Check that stable is warm before a retry: a new rollout takes its Ready
  pods as warm.
- `WarmUpTimeout`: the canary's hit rate did not plateau, or stayed too far below
  stable, for `waitFor.timeout`.
  Usually it cannot hold the working set at its share and replica count. Raise
  `canaryReplicas` or lower `setWeight` before a retry.

To retry after either, set `deploymentRef` to the stable Deployment, wait for the
phase `Stable`, and set it back.

The stable class is never listed in `percent`. A listed stable class would not
take back the share of a canary that has no Ready pod, and those requests would
get `503`.

### Protection

The controller marks Deployments with the annotation `rollout.llm-d.ai/protect`.
With `protectDeployments: true`, the API server enforces the marks:

| Mark | Set on | Rejected |
|---|---|---|
| `deletion` | the stable Deployment | deleting it |
| `template` | the stable Deployment, and the others while they are part of a rollout | changing the pod template, including `kubectl rollout restart` |

Scaling, and deleting the namespace, stay allowed. For an emergency change,
remove the marks first:

```shell
kubectl -n <namespace> annotate deployment <name> rollout.llm-d.ai/protect-
```

The controller sets them again when the next rollout starts or the current one is
promoted, not before. The marks stay when the InferenceCanary is deleted or the
controller is gone, and are removed the same way.

### Signals

| Signal | Source | Compared |
|---|---|---|
| ITL p95 | `vllm:inter_token_latency_seconds` | from the start |
| Errors | EPP selections minus vLLM completions | from the start |
| Overflow | `revision_overflow_total` from the canary | from the start |
| Share gap | canary part of `revision_selection_total` | from the start |
| TTFT p95 | `vllm:time_to_first_token_seconds` | after `waitFor: Warm` |

A sample with fewer than `minRequests` per version does not count. The rollout
holds its share until there is enough traffic.

## Limits

- The error rate is an estimate, because no metric reports errors per revision.
  A noise margin of `2 * sqrt(1/stable + 1/canary)` requests is added to
  `maxErrorRateIncreasePercent`: 15 points at 700 and 230 requests, 4 points at
  7000 and 3000. Use a longer `analysis.window` to detect smaller increases.
  Requests that are long compared to the window also look like errors.
- If EPP is down, the standalone chart's Envoy sends requests to any Ready pod
  in the pool, including pending ones. The controller cannot prevent it.
- A pod without any class label gets traffic until the controller labels it.
- `trafficSplit.routes` to the canary add traffic on top of its percent, which
  widens the share gap.
- `abort` has no effect after `Switching`. To go back, set `deploymentRef` to
  the previous Deployment.
- Deleting the InferenceCanary leaves the split, labels, and replicas as they are.
- An HPA on the canary or on the previous Deployment conflicts with scaling. An
  HPA on stable holds the rollout each time it adds a pod, until that pod is warm.
- A restarted stable pod counts as warm only after `minRequests` in each of three
  windows. With less traffic per pod the hold ends in a rollback.
- If all stable pods restarted, and stable had fewer than `minRequests` in the
  three windows before, there is no hit rate to compare with. A plateau is then
  enough.
- The main container is the one named by `kubectl.kubernetes.io/default-container`,
  or else the first.

## Develop

```shell
make generate   # CRD and deepcopy; run it first in a new checkout, deepcopy is not committed
make build      # bin/manager
make test       # unit and integration tests with the race detector
make verify-chart # lint the chart and validate what it renders
make e2e        # acceptance scenarios on a k3s cluster
make e2e-router # render test/e2e/testdata/router.yaml from the llm-d-router chart
```

- Unit tests sit next to the code and cover analysis and the state machine.
- `test/integration` runs the controller binary with the chart's RBAC against a real
  API server; pods and Prometheus are simulated. It needs no Docker. The first
  run downloads the API server and etcd.
- `test/e2e` needs only Go and Docker. It starts k3s in a container and removes
  it afterwards. Images missing from the local Docker are pulled. `EPP_IMAGE` is
  required: an Endpoint Picker that meets the requirements above, built for the
  machine's architecture.
