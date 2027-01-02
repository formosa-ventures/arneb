# Kubernetes

The Helm chart in `charts/arneb` runs one coordinator and a set of workers
from the release image `ghcr.io/formosa-ventures/arneb`. Every release
publishes the image for `linux/amd64` and `linux/arm64`, tagged with the
full version (`0.3.12`), the minor version (`0.3`) and `latest`. <!-- x-release-please-version -->

## Install

Every release publishes the chart to GHCR as an OCI artifact, with the
release's version. It needs Helm 3.8 or later and no `helm repo add`:

```bash
helm install arneb oci://ghcr.io/formosa-ventures/charts/arneb -f my-values.yaml
```

Without `--version` Helm takes the newest release.
Add `--version 0.3.12` to pin one. <!-- x-release-please-version -->
`helm show values oci://ghcr.io/formosa-ventures/charts/arneb` prints every
value. The chart can also be installed from a checkout of the repository
(`helm install arneb ./charts/arneb`).

Without any values the chart starts one coordinator and two workers with no
tables or catalogs and no authentication, reachable only inside the cluster
(a `ClusterIP` Service): enough to connect and run `SELECT 1`.

A minimal `my-values.yaml` declares what every node reads. Tables and
catalogs must be reachable from every pod, usually through object storage:

```yaml
config: |
  [[catalogs]]
  name = "datalake"
  type = "hive"
  metastore_uri = "hive-metastore.data:9083"
  default_schema = "default"

  [storage.s3]
  region = "us-east-1"

worker:
  replicas: 4
  resources:
    requests: { cpu: "4", memory: 16Gi }
    limits: { memory: 16Gi }
```

Then connect through the coordinator's Service:

```bash
kubectl port-forward svc/arneb 5432:5432
psql -h 127.0.0.1 -p 5432
```

The Service also exposes the Trino client protocol (8080), the Web UI and
Prometheus `/metrics` (6432), and Flight RPC (9090), which workers use to
register.

## What the chart deploys

| Object | Purpose |
|---|---|
| Deployment `<release>-coordinator` | One coordinator. It is replaced, never rolled (`strategy: Recreate`), because two coordinators behind one Service would split worker heartbeats between them. |
| Service `<release>` | pgwire, Trino, Web UI and Flight on the coordinator. |
| Deployment `<release>-worker` | `worker.replicas` workers (default 2). Each registers under its pod name and advertises its pod IP. |
| ConfigMap `<release>-config` | `config` as `/etc/arneb/config.toml` on every pod. |
| Secret `<release>-cluster` | The cluster secret, unless `clusterSecret.existingSecret` is set. |
| PersistentVolumeClaim `<release>-coordinator-state` | The coordinator's [state file](/guide/configuration#state) (API tokens), unless `coordinator.state.persistence.enabled` is false or `existingClaim` is set. |
| PodDisruptionBudget `<release>-worker` | At most one worker disrupted at a time. |

The chart sets each pod's role, bind address and pgwire port, and sets
these per pod, so `config` should leave them out of `[cluster]`:

| Variable | Value |
|---|---|
| `ARNEB_CLUSTER_COORDINATOR_ADDRESS` | `<release>:9090` |
| `ARNEB_CLUSTER_WORKER_ID` | the pod name |
| `ARNEB_CLUSTER_ADVERTISED_ADDRESS` | `<pod IP>:9090` |

The chart assumes the default `rpc_port` of 9090. It also turns off
Kubernetes service links (`enableServiceLinks: false`): a Service named
`arneb` would otherwise inject `ARNEB_PORT=tcp://…` into every pod in the
namespace, and Arneb reads `ARNEB_PORT` as its pgwire port. Arneb ignores
an `ARNEB_PORT` or `ARNEB_TRINO_PORT` of that form and logs a warning, but
other service-link variables can still collide, so set the same on any
other pod in the namespace that runs Arneb.

## Values

| Value | Default | Description |
|---|---|---|
| `image.repository` / `image.tag` | `ghcr.io/formosa-ventures/arneb` / chart `appVersion` | Every node must run the same release. |
| `config` | `""` | TOML shared by every pod. |
| `existingConfigSecret` | `""` | Use key `config.toml` of this Secret instead of `config`. |
| `auth.password` | `false` | Notes only: `true` switches the post-install notes to the API-token flow; it does not turn on server auth (the server reads its auth from the config). An inline `config` with `type = "password"` is detected without it; the chart cannot read an `existingConfigSecret`, so set it yourself there. |
| `clusterSecret.existingSecret` / `.key` | `""` / `secret` | Cluster secret to use instead of a generated one. |
| `logLevel` | `info,arneb::profile=warn` | `RUST_LOG` for every pod. |
| `extraEnv`, `envFrom` | `[]` | Extra environment, e.g. catalog passwords. |
| `extraVolumes`, `extraVolumeMounts` | `[]` | Extra volumes on every pod, e.g. TLS certificates. |
| `coordinator.service.type` | `ClusterIP` | Use `LoadBalancer` to reach the coordinator from outside the cluster. |
| `coordinator.trino.enabled` | `true` | Trino client protocol listener. |
| `coordinator.state.persistence.enabled` | `true` | Keep the coordinator state on a PVC. When false it is an `emptyDir` and API tokens are lost when the pod restarts. |
| `coordinator.state.persistence.size` / `.storageClass` | `1Gi` / `""` | An empty `storageClass` uses the cluster default. |
| `coordinator.state.persistence.existingClaim` | `""` | Use this PVC instead of creating one. Ignored when `enabled` is false. |
| `worker.replicas` | `2` | Number of workers. |
| `worker.drainTimeoutSecs` | `120` | `ARNEB_DRAIN_TIMEOUT_SECS` on workers. |
| `worker.terminationGracePeriodSeconds` | drain timeout + 30 | Must stay above the drain timeout. |
| `worker.podDisruptionBudget.enabled` | `true` | |
| `coordinator.*` / `worker.*` `resources`, `nodeSelector`, `tolerations`, `affinity`, `podAnnotations`, `extraArgs` | empty | Per role. |
| `coordinator.extraContainers` | `[]` | Sidecar containers in the coordinator pod, for example a proxy that makes a service reachable on localhost. |

Pods run as uid 10001 with no added capabilities. Changing `config`
restarts every pod.

## Secrets

- **Cluster secret.** Without `clusterSecret.existingSecret`, the chart
  generates a random 48-character secret on install and keeps it on
  upgrade. Every pod reads it as `ARNEB_CLUSTER_SECRET`. To rotate it,
  update the Secret and restart all pods together. Keep it set: the
  coordinator serves catalog passwords and storage keys to the workers over
  cluster RPC, and without a secret it refuses to start while a catalog
  carries one (see
  [Upgrading to v0.2.0 (runtime config)](/guide/configuration#upgrading-to-v020-runtime-config)).
- **Users and credentials.** A config with `[auth]` users or storage keys
  belongs in a Secret: create one with a `config.toml` key and set
  `existingConfigSecret`. Catalog passwords can also come from
  `ARNEB_CATALOG_<NAME>_PASSWORD` through `extraEnv` or `envFrom`.
- **Trino listener under password auth.** The coordinator refuses to start
  with `[auth] type = "password"` and the Trino listener on but no `[tls]`,
  since Trino clients send passwords with Basic auth. Configure `[tls]`, or
  set `coordinator.trino.enabled=false` if no Trino client connects.
- **TLS.** Mount certificates with `extraVolumes` / `extraVolumeMounts` and
  point `[tls]` and `[cluster.tls]` at them. Workers advertise their pod IP,
  so each worker's cluster TLS certificate must carry its pod IP as an IP
  SAN. Certificates have no IP wildcards, so this means one certificate per
  pod, for example from cert-manager's CSI driver. The chart does not yet
  give workers stable DNS names. See
  [Securing the Cluster](/guide/distributed#securing-the-cluster).
- With password auth, the Web UI binds to `127.0.0.1` unless `[web]
  bind_address` is set, so the Service's web port only answers when it is.

## OAuth for MCP

`[oauth]` (see [MCP Server: OAuth](/guide/mcp#oauth)) goes in the coordinator
config like any other section, or in `ARNEB_OAUTH_*` through `extraEnv`.

- **A TLS-terminating ingress is required** for anything but loopback. The
  Web port speaks plain HTTP, so a `https` `resource` URL has to be served by
  an ingress or proxy that terminates TLS in front of the coordinator's Web
  port and forwards `/mcp` and `/.well-known/oauth-protected-resource`.
  The metadata document is served at the host root, whatever the path of
  `resource`: for `resource = https://h/arneb/mcp` its URL is
  `https://h/.well-known/oauth-protected-resource/arneb/mcp`, so a proxy that
  forwards only `/arneb/*` must route that path too, unchanged. Arneb
  answers the document at that exact path (RFC 9728), so the proxy must not
  strip `/arneb` from it. Only when `resource`'s path is exactly `/mcp`
  does Arneb also answer the bare `/.well-known/oauth-protected-resource`
  (for clients that only probe the root); behind a prefix the bare path is
  `404`, and an ingress shared with other protected resources must not
  route the host-wide bare path to Arneb, or Arneb would answer discovery
  for them. Every other path under it is `404`.
  `resource` is the public URL of that ingress plus `/mcp`; the IdP must put
  the same URL in the token's `aud`. Arneb refuses a plain-`http` `issuer` or
  `resource` unless the host is loopback.
- **The coordinator pod must reach the issuer** (discovery document and JWKS)
  over `https`. The image ships CA certificates, so a public CA works; for a
  private CA, mount the bundle and point `SSL_CERT_FILE` at it with
  `extraEnv`.
- The Web port binds to `127.0.0.1` under password auth unless `[web]
  bind_address` is set; set it so the ingress can reach the Service.

## Coordinator state

Under `[auth] type = "password"` the coordinator keeps its users and
[API tokens](/guide/http-api#api-tokens) in a state file. The chart mounts a
volume at `/var/lib/arneb` on the coordinator only and sets
`ARNEB_STATE_PATH=/var/lib/arneb/state.json`, so tokens survive a pod
restart and an upgrade. Workers have no state volume.

The chart's own PVC is deleted by `helm uninstall`, and with it every
token. For production, create the PVC yourself and set
`coordinator.state.persistence.existingClaim` so it outlives the release.
The volume holds credential verifiers: restrict who can read it. The state
file is mode `0600`.

### Upgrading an existing release

- The chart now sets `ARNEB_STATE_PATH`. Users from `[[auth.users]]` still
  follow the ConfigMap on every rollout: a changed `password_hash` or a
  removed user revokes that user's API tokens. See
  [State](/guide/configuration#state).
- If your config lives in an `existingConfigSecret` with password auth, set
  `auth.password=true` to get the API-token flow in the post-install notes
  (earlier chart versions assumed it for any `existingConfigSecret`).
- `coordinator.state.persistence.enabled` defaults to `true`, so
  `helm upgrade` creates a PVC. On a cluster without a default StorageClass
  the `Recreate` rollout leaves the coordinator `Pending`: set
  `coordinator.state.persistence.storageClass` or `existingClaim`, or set
  `persistence.enabled=false`.
- Under `[auth] type = "none"` the state is unused, so
  `persistence.enabled=false` is fine there.

## Restarts and upgrades

When Kubernetes stops a worker (a rollout, a node drain, a scale-down), the
worker drains: it stops taking new queries, finishes the ones it runs, and
then exits. Queries keep succeeding while workers roll one at a time. See
[Stopping a Worker](/guide/distributed#stopping-a-worker).

An upgrade to a new Arneb release is a short full restart instead: the
coordinator is replaced, it admits only workers on its own release, and the
queries in flight fail. Run it when the cluster is quiet. See
[Versions](/guide/distributed#versions).

## Acceptance test

`.github/workflows/kubernetes.yml` runs `scripts/k8s-smoke/run.sh` on every
pull request. It installs the chart on kind with 1 coordinator and 2
workers, runs the 22 TPC-H queries at SF1 and checks each result against
DuckDB, deletes a worker pod while queries run on it, and checks that the
queries succeed, the replacement registers, and an upgrade keeps the
cluster secret. To run it locally (needs Docker, kind, Helm, and Python
with `duckdb` and `psycopg[binary]`):

```bash
docker build -f docker/arneb/Dockerfile -t arneb:ci .
python scripts/k8s-smoke/gen_tpch.py /tmp/tpch 1
scripts/k8s-smoke/run.sh /tmp/tpch
```

`.github/workflows/acceptance.yml` runs the headless acceptance scenario
(`scripts/k8s-smoke/acceptance.sh`) on kind: password auth, a hive catalog,
OAuth through Keycloak, a coordinator restart by `helm upgrade` and a worker
pod replaced. It takes 15–20 minutes, so it runs nightly, on demand, and on
pull requests that touch the server, its protocols and cluster RPC, the
chart, the image, the scripts or the dependencies (`Cargo.lock`, a
`Cargo.toml`).
