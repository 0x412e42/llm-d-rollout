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
- Prometheus that scrapes EPP and the model-server pods with `namespace` and `pod`
  labels. Profiles for vLLM and SGLang are included, see [Metrics profiles](#metrics-profiles).
- One Deployment per version. The version label is in the selector and in the
  pod template. The template carries `track: pending`; `track` is not in the
  selector. The controller refuses to start a rollout otherwise.
- Model-server pods that finish running requests when they stop, for example with a
  `preStop` sleep and a long enough `terminationGracePeriodSeconds`. Stable pods leave
  while they serve traffic.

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

### Choosing a revision

The value of `versionLabel` names a version. The controller only checks whether two
values are equal: a canary with the version of stable starts no rollout.

Derive it from what determines the behavior of the pods: the digest of the image, the
engine args and env, and the engine config. Do not use the git commit:

- Most commits do not change the model server. Each would still replace every pod and
  drop its warm cache.
- A repository often holds several models. A commit for one would roll out all of them.
- The commit does not cover everything. An image rebuilt from the same commit can differ.

`config/charts/sample-model` does this in the helper `model.revision`:

```shell
helm upgrade --install my-model config/charts/sample-model -n <namespace> -f my-model.yaml \
  --set-string image.tag=<tag> --set image.digest=sha256:<digest> --set-string sourceCommit=<commit>
```

- Changed content gets a new Deployment and, if the config changed, a new immutable
  ConfigMap. Helm keeps the earlier ones, because stable still runs on them.
- Without `image.digest` the tag is hashed, and Helm warns: an image pushed again under
  the same tag is not rolled out, but new pods may run it.
- Only the reference to a Secret in `env` is hashed, not its content.
- Other changes of the pods, such as `resources`, are refused for a deployed revision,
  because they would restart its pods in place. Set another `revisionSalt` to roll them out,
  or to roll out the same content again.
- To go back, run `helm upgrade` with the earlier values. `helm rollback` would also restore
  the number of replicas from that time.
- The chart looks up Deployments in the cluster, which `helm template` and Argo CD cannot do.
  They would start every revision with `stableReplicas` pods.
- `helm uninstall` leaves the Deployments running. Delete them, and ConfigMaps no longer
  used, by the label `app.kubernetes.io/instance`.

The commit and the tag are in the annotations `rollout.llm-d.ai/source-commit` and
`rollout.llm-d.ai/image-tag` of the Deployment. The controller shows them in events and in
`status`, as `sourceCommit` and `imageTag`, and never decides on them. The commit is that of
the last release with this content.

## How it works

| Phase | What happens |
|---|---|
| `Preparing` | The split pins canary, old, and pending to 0, and every EPP replica must report share 0 for the canary. |
| `Progressing` | Steps run. `setWeight` finishes when the pods are Ready and every EPP replica reports the share they should have. |
| `Promoting` | Canary pods replace the remaining stable pods. |
| `Switching` | Canary pods become stable, then the canary share is removed. |
| `RollingBack` | Stable gets its pods and all traffic back, and the canary scales to 0. See [Rollback](#rollback). |

Each reconcile carries out the effects of the phase in `status`, then records at
most one decision. The next reconcile acts on it, so a restart at any point
repeats idempotent work and continues.

### Replicas and weight

`stableReplicas` is the size of the pool, both versions together. The controller derives
the pods of each version from `setWeight`, and never runs more than `stableReplicas` plus
`replacement.maxSurge` pods, except during a rollback. For `stableReplicas: 10`:

| `setWeight` | Canary | Stable | Canary share |
|---|---|---|---|
| 5 | 1 | 10 | 5%, fixed in `percent` |
| 10 | 1 | 9 | 1/10 |
| 15 | 2 | 8 | 2/10 |
| 50 | 5 | 5 | 5/10 |
| 100 | 10 | 0 | all |

- Below the share of one pod, one canary pod runs with a fixed percent. Stable keeps all
  its pods, or one less with `maxSurge: 0`.
- From one whole pod on, the canary is not listed in `percent`, and EPP splits by Ready
  pods. The canary pods are rounded up, but a weight below 100 leaves at least one stable
  pod. `status.appliedPercent` shows the resulting share.
- Between the two, the canary gets the percent that equals the share of its pod before it
  is taken off the list, so the share does not jump. `status.trafficSplit` tells which of
  the two is in use.

Pods are replaced one at a time. With `maxSurge: 1`, the default, a stable pod leaves once
the new canary pod is Ready and EPP counts it. With `maxSurge: 0` the stable pod leaves
first, for clusters without a spare GPU: one pod less serves until the canary pod is Ready,
and no analysis runs meanwhile. It needs at least 2 `stableReplicas`.

Between two replacements, also within one `setWeight`, the rollout:

1. waits until the hit rate of all canary pods together has reached a plateau. EPP may send
   nothing to a cold pod while warm ones cope, so pods are not checked one by one. After
   `replacement.warmUpTimeout`, 10m by default, it continues with the event
   `ReplacementNotWarm`.
2. runs `replacement.healthCheck`, an `analyze` with the check `Health`. If it fails, the rollout
   rolls back.

With the shipped presets, TTFT is judged only where the steps have `check: Latency`. Promotion after the last step
works the same way up to 100%, so the last step needs no particular weight.

A new `stableReplicas` applies from the next `setWeight` or promotion.

### Rollback

The path depends on `status.rollbackCause`. If the cause rejects the version, the canary may
be bad and loses its traffic at once:

1. The canary goes back into `percent` with 0, so stable gets all traffic, even if it has few
   pods left. Those can be overloaded until the others are Ready. If stable has no Ready pod,
   the canary keeps its traffic until there is one.
2. Stable scales to `stableReplicas`.
3. Once EPP confirms the share of 0, the canary scales to 0. This does not wait for
   the new stable pods: they may need the GPUs of the canary, which no longer gets traffic.

The other causes, listed [below](#holds-and-warm-up), say nothing against the canary, so it
helps to serve until stable is back. The replacements run in reverse, one at a time: with
`maxSurge: 1`, a stable pod is Ready before a canary pod leaves. At least `stableReplicas`
pods serve, or one less with `maxSurge: 0`. There are no warm-up or health checks in between.
If the pods of a change are not Ready within `progressTimeout`, or the canary has no Ready pod
left, the rollback continues on the first path.

If EPP does not confirm a share within 2 minutes, the event `RollbackNotAcknowledged` reports
it, and the rest of the rollback does not wait for EPP. It may then still use the canary, so on
the first path the canary gives up its pods one by one as stable pods become Ready, and the
rest after `progressTimeout`. No rollback waits for a warm stable cache.

### Holds and warm-up

A cold stable cache makes the canary look better than it is. So the canary gets no pods
or traffic until the hit rate of all stable pods together has reached a plateau. If
stable has been warm for three windows, this takes no time. After that, and before
`Switching`, the rollout holds whenever a stable pod starts or its main container
restarts. It continues by itself, and repeats the samples of the current step, once all
stable pods are Ready and their common hit rate:

- has reached a plateau, and
- is at least `stableDisruption.minHitRatePercent`, 80 by default, of its level before
  the disruption.

Pods are not checked one by one. EPP prefers pods that have a prefix cached, so a
replacement can stay almost without traffic, and then it does not affect the comparison.
While it is cold, the remaining stable pods carry its tenants. Stable may then look
slower, and the comparison leans towards the canary.

Both holds have the `Paused` condition reason `StableDisrupted`. If one takes longer
than `stableDisruption.timeout`, 1h by default, the rollout rolls back. `spec.paused`
stops this timeout too, and has none of its own.

EPP keeps its index of the caches in memory. After it restarts, requests miss the
cache on both versions until it has learned the index again. When an EPP pod or its
container starts during a rollout, the next `analyze`, or the current
one, holds with the `Paused` condition reason `RouterRestarted`. Once the hit rates
of stable and canary have reached a plateau, that step starts over without its
earlier samples. `stableDisruption.timeout` limits this hold too.

Before its first sample, an `analyze` whose check has a cache-sensitive criterion, such as
`Latency`, waits until the canary's hit rate has reached a plateau and is at least
`warmUp.minHitRatePercent` of the hit rate of stable. A lower plateau holds the share with
the `Paused` condition reason `CanaryBelowStableHitRate` until the hit rate rises or
`warmUp.timeout` expires. Both settings default to those of the preset, 80 and 15m for
`Latency`. Set `minHitRatePercent` to 0 to accept any plateau. Without enough stable traffic
to compare with, a plateau is enough. The wait comes once per `setWeight`, and
`analyze.timeout` starts after it.

`minHitRatePercent` is only the gate before the samples. TTFT depends on the miss rate, `1 -
hit rate`: if stable hits 90% and the canary 95% of that, 85.5%, the canary still
prefills about 1.5 times as many tokens. So a cache-sensitive criterion fails a
sample only if the canary's hit rate is at most `analysis.maxHitRateGapPoints`, 3
percentage points by default, below stable. Otherwise the sample is inconclusive, and
the share is held with the same reason. If that lasts for `warmUp.timeout`, the rollout
rolls back with `WarmUpTimeout`, which does not reject the version. The other criteria and
overflow fail a sample at any hit rate, and a sample within all limits passes at any hit
rate.

How long the canary takes to warm up also depends on `revisionGating.affinity` of the
screener, which the controller does not read. The finer the key, the more prefixes the canary has to
cache. With a session key, sessions that share a long prompt go to both versions, so
the canary needs nearly every prompt even at a low weight. With a tenant key it needs
only the prompts of its own tenants.

The key can come from any request header: name yours in `affinity.sources` of the EPP
config. The controller has no setting for it.

- Multi-turn traffic: a session key keeps the turns of a chat on one version.
- Single-turn traffic: a session key gains nothing. Use a tenant key, such as
  `sources: [{header: <your-tenant-header>}]`, or `affinity.prefixCache` for pre-tokenized
  requests. Without `sources`, chats are keyed by their prefix up to and including the
  first user message, which is as fine as a session.

`status.rollbackCause`, also the reason of the `Progressing` condition, tells why
a version was rolled back. Every cause rejects the version, except five:

- `AckTimeout`: an EPP replica did not report the share that was set within
  `progressTimeout`. Check that EPP reloads its config and that Prometheus scrapes
  every replica.
- `InsufficientData`: `analyze` did not get enough samples that count within its
  `timeout`, mostly because a version had fewer than `minRequests` per window.
- `RouterWarmUpFailed`: the hit rates did not settle after EPP restarted, often
  because a version had fewer than `minRequests` per window.
- `StableWarmUpFailed`: stable stayed cold, which says nothing about the canary.
  Usually it had fewer than `minRequests` per window, or a pod did not become Ready.
- `WarmUpTimeout`: for `warmUp.timeout`, the canary's hit rate did not plateau or
  stayed below `minHitRatePercent`, or during the samples a cache-sensitive criterion, such
  as TTFT, was beyond its limit while the hit rate stayed beyond `maxHitRateGapPoints`.
  Usually its pods cannot hold the working set at their share. Raise
  `stableReplicas` or lower `setWeight` before a retry.

To retry after one of these, set `deploymentRef` to the stable Deployment, wait for the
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

### Checks

A step is one of `setWeight`, `analyze`, and `pause: <duration>`, which only waits.
`analyze.check` names a check: a set of criteria that every sample must meet. The chart
ships two in `analysisPresets`:

| Check | Criterion | Limit | |
|---|---|---|---|
| `Health` | `errorRate` | +5 percentage points | |
| | `itlP95` | +20% | |
| `Latency`, includes `Health` | `ttftP50` | +20% | cache-sensitive |
| | `ttftP99` | +100% | cache-sensitive, `minRequests: 200` |

A criterion compares one signal of the canary with stable:

| Field | Meaning |
|---|---|
| `signal` | Name of a signal in the [metrics profile](#metrics-profiles). |
| `quantile` | Value of `{{.Quantile}}` in the query. Required if the query uses it, refused otherwise. |
| `maxIncreasePercent` | Limit relative to stable, for latencies. |
| `maxIncreasePoints` | Limit in percentage points, for signals that are a rate from 0 to 1. A [margin for noise](#limits) is added. Set exactly one of the two limits. |
| `cacheSensitive` | The signal is worse on a cold cache. `analyze` [waits for a warm one](#holds-and-warm-up) first, and a low hit rate makes a failure inconclusive. |
| `minRequests` | If a version has fewer in the window, the criterion is skipped. |

The p99 of TTFT is only a guardrail against a much slower tail. With fewer than 200
requests it is close to the maximum, so it is skipped.

`spec.analysis.checks.<check>.<criterion>` changes a criterion of a preset, field by field, or
adds one. A change of `Health` also applies to `Latency`, which includes it, and to
`replacement.healthCheck`. A name without a preset declares a check of its own. If that is
cache-sensitive, the step has to set both fields of `analyze.warmUp`.

This example raises one limit and adds the latency of whole requests. First, define the
signal in the values of the controller chart:

```yaml
metricsProfiles:
  vllm:
    e2e: >-
      histogram_quantile({{.Quantile}}, sum by (le) (rate(vllm:e2e_request_latency_seconds_bucket{namespace="{{.Namespace}}",pod=~"{{.Pods}}"}[{{.Window}}])))
```

Then use it in the InferenceCanary:

```yaml
spec:
  analysis:
    checks:
      Latency:
        ttftP50: {maxIncreasePercent: 30}
        e2eP90: {signal: e2e, quantile: 0.9, maxIncreasePercent: 25, cacheSensitive: true}
```

The latency of whole requests depends on the length of the answers, so it suits only versions
that get similar requests. To use the criterion in every InferenceCanary, add it to
`analysisPresets.Latency.criteria` of the chart values instead.

The API server rejects a spec with missing fields or values out of bounds. What depends on the
presets, the metrics profile or the order of the steps, such as an unknown check, is found by
the controller: it sets `Degraded`, which lists every problem with its field. The controller refuses to start with a preset that is invalid or fits
no profile.

Two failures do not belong to a criterion, and every check has them: more than
`analysis.maxOverflowPercent` of the canary's requests went to another version because it was
full, or the canary got no requests at all.

The error rate does not come from the profile alone. Requests that EPP sent to a version,
`revision_selection_total`, count as failed unless `requests` and `errorRate` of the profile
say that they succeeded.

A sample with fewer than `minRequests` per version does not count. The rollout holds its
share until there is enough traffic, or until `analyze.timeout`, 1h by default, has
passed since the step began. Then it rolls back with `InsufficientData`, which does not
reject the version. The timeout starts again when a disruption of stable or a restart of
EPP repeats the step, and `spec.paused` stops it. The first sample after low traffic
does not count either: requests that are still running would look like errors. The next
one follows a full window later.

A sample fails if the canary got no requests at all, although its share of the traffic
would be at least `minRequests`. Otherwise the observed share is only a diagnostic, in
`status.observedShare`. With affinity each key belongs to one version, so the share
depends on which keys the canary has and does not converge with more requests. That EPP
applies the share that was set is checked by `setWeight`. If the observed share is off
by more than half of the smaller of the two shares, for example below 10% or above 30%
at `setWeight: 20`, the event `ShareDeviates` reports it once per `setWeight`.

### Metrics profiles

A profile has one PromQL query for each signal of the model server. Any name is possible;
`requests` is required, and `hitRate` has the special role below. `spec.metrics.profile`
selects it: `vllm`, the default, `sglang`, or a name of your own. Profiles are in
`metricsProfiles` of the chart values, which also describe the variables of a query.
Helm merges values, so you can override a single signal.

The `sglang` profile is a starting point. Its metric names come from the source of
SGLang, and it was not checked against a real SGLang server. Verify the names for your
version, and override the signals that differ in your values. `MetricsReady` reports a
wrong name, except for `sglang:num_aborted_requests_total`: SGLang exports it only after
the first abort, so without it the query assumes no errors. If your version has no
`sglang:cached_tokens_total`, a gauge is a fallback for the hit rate:

```yaml
metricsProfiles:
  sglang:
    hitRate: >-
      avg(avg_over_time(sglang:cache_hit_rate{namespace="{{.Namespace}}",pod=~"{{.Pods}}"}[{{.Window}}]))
```

The gauge holds the hit rate of the last prefill batch, so its average ignores how much
traffic each pod gets, and a pod without traffic keeps its last value. A cold replacement
of a stable pod can then hold the rollout until `stableDisruption.timeout`, although it
does not affect the comparison.

A change of the profiles or presets restarts the controller, which refuses to start with an invalid
one. To add or replace a query for one InferenceCanary without that, set it in
`spec.metrics.signals`, which is merged over the profile:

```yaml
spec:
  metrics:
    profile: vllm
    signals:
      queueTime: >-
        histogram_quantile({{.Quantile}}, sum by (le) (rate(vllm:request_queue_time_seconds_bucket{namespace="{{.Namespace}}",pod=~"{{.Pods}}"}[{{.Window}}])))
  analysis:
    checks:
      Health:
        queueTimeP95: {signal: queueTime, quantile: 0.95, maxIncreasePercent: 50}
```

The template variables and the validation are those of the profiles, but an invalid query only
sets `Degraded` and blocks this InferenceCanary until it is fixed; a rollback still finishes.
An empty query removes the signal, like `null` in a profile. A change applies from the next
sample, also during a rollout.

The queries run with the Prometheus access of the controller. A query without
`{{.Namespace}}` can read the metrics of other namespaces, so whoever may edit an
InferenceCanary can as well. In a trusted cluster that is fine; otherwise, put
[prom-label-proxy](https://github.com/prometheus-community/prom-label-proxy) in front of
Prometheus. The proxy does not protect the controller itself: a query is a Go template, and
one with a huge loop can stall it or use up its memory.

Before a rollout starts, the controller runs the queries of `requests`, `hitRate`, and the
checks it will use on the pods of stable. If one
fails or has no data, the rollout does not start, and the condition `MetricsReady` is
`False` and names the signal. The check repeats every 30 seconds. A stable version
without traffic has no latencies, so its rollout waits as well.

`hitRate` is optional. If a profile sets it to `null`, `status.hitRateGates` is `Off`:

- `analyze` does not wait for a warm canary, and the holds for a cold stable or a restarted EPP do not
  wait for a warm cache. The event `WarmUpSkipped` reports each of them.
- Cache-sensitive criteria always fail a sample, even if the canary is only cold. If the
  model server caches prefixes, do not use them.

If the profile has a hit rate but a window has no data for it, the hit rate is unknown,
not 0: the canary does not count as warm, and a failed cache-sensitive criterion is inconclusive.

## Limits

- Both versions are read with the same profile, so a rollout cannot replace one model
  server with another.
- The error rate is an estimate, because no metric reports errors per revision.
  A noise margin of `2 * sqrt(1/stable + 1/canary)` requests is added to
  `maxIncreasePoints`: 15 points at 700 and 230 requests, 4 points at
  7000 and 3000. Use a longer `analysis.window` to detect smaller increases.
  Requests that are long compared to the window also look like errors.
- A cache miss can take ten times as long as a hit. If about 1% of the requests miss, p99
  sits on the step between the two and can jump to the other side by chance, on either
  version. A healthy canary can then fail samples. If that happens, raise
  `maxIncreasePercent` of `ttftP99` above the step, 1000 for the example.
- If EPP is down, the standalone chart's Envoy sends requests to any Ready pod
  in the pool, including pending ones. The controller cannot prevent it.
- A pod without any class label gets traffic until the controller labels it.
- `trafficSplit.routes` to the canary add traffic on top of its percent, and
  `affinity.prefixCache` may exceed it by `shareSlack`.
- The version of an affinity key depends only on its value and the shares. With few
  tenants, or a few that send most requests, the canary can get far more or less traffic
  than its share. If it has no active tenant at all, the check fails and a healthy
  canary is rejected.
- `abort` has no effect after `Switching`. To go back, set `deploymentRef` to
  the previous Deployment.
- Deleting the InferenceCanary leaves the split, labels, and replicas as they are.
- An HPA on either Deployment conflicts with the controller, which sets the replicas of
  both during a rollout. Remove it, or pause it, before a rollout.
- Stable gets worse as its pods leave, because their prefixes move to the others. The later
  a check runs in a rollout, the easier it is to pass.
- With few stable pods left, stable may have fewer than `minRequests` per window. The check
  between replacements then ends in `InsufficientData`.
- The ReplicaSet chooses which stable pod leaves, which can be the warmest one.
- The previous version has no pods left after a promotion. Going back to it is a new
  rollout.
- Stable counts as warm only after `minRequests` in each of three windows. With less
  traffic the canary gets no pods, and one in progress does not survive a stable pod that
  starts: the hold ends in a rollback.
- If stable had fewer than `minRequests` in the three windows before a disruption, there
  is no hit rate to compare with. A plateau is then enough.
- EPP pods are found through the Deployment that mounts the ConfigMap
  `spec.epp.configMap`. Restarts of an EPP that runs without a Deployment, or gets its
  config another way, go unnoticed. If no such pod is found when a rollout starts, the
  event `RouterNotFound` warns about it.
- The main container is the one named by `kubectl.kubernetes.io/default-container`,
  or else the first.

## Develop

```shell
make generate   # CRD and deepcopy; run it first in a new checkout, deepcopy is not committed
make build      # bin/manager
make test       # unit and integration tests with the race detector
make verify-chart # lint the charts and validate what they render
make e2e        # acceptance scenarios on a k3s cluster
make e2e-router # render test/e2e/testdata/router.yaml from the llm-d-router chart
```

- Unit tests sit next to the code and cover analysis and the state machine.
- `test/profiles` compares the queries of both profiles with golden files and reads them
  from a fake Prometheus. After a change of a profile, run
  `go test ./test/profiles -update`.
- `test/integration` runs the controller binary with the chart's RBAC against a real
  API server; pods and Prometheus are simulated. It also installs releases of
  `sample-model`. It needs no Docker. The first
  run downloads the API server and etcd.
- `test/e2e` needs only Go and Docker. It starts k3s in a container and removes
  it afterwards. Images missing from the local Docker are pulled. `EPP_IMAGE` is
  required: an Endpoint Picker that meets the requirements above, built for the
  machine's architecture. The simulator emits only vLLM metrics, so e2e does not
  cover the `sglang` profile.
