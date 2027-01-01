# Arneb

[Arneb](https://arneb.io) is a distributed SQL query engine written in Rust:
federated queries over Hive, Iceberg, PostgreSQL, MySQL, ClickHouse, SQL Server,
Oracle, Kafka, MongoDB, Elasticsearch and files on object storage, for PostgreSQL and Trino clients. This chart runs one coordinator
and a set of workers from the release image
`ghcr.io/formosa-ventures/arneb`.

## Install

```bash
helm install arneb oci://ghcr.io/formosa-ventures/charts/arneb -f my-values.yaml
```

Helm 3.8 or later. The chart version is the Arneb version, and the image tag
defaults to it; every node must run the same release.

Without any values the chart starts one coordinator and two workers with no
tables or catalogs and no authentication, reachable only inside the cluster.
A minimal `my-values.yaml` declares what every node reads and how large the
pods are:

```yaml
config: |
  [[catalogs]]
  name = "datalake"
  type = "hive"
  metastore_uri = "hive-metastore.data:9083"
  default_schema = "default"

  [storage.s3]
  region = "us-east-1"

coordinator:
  resources:
    requests: { cpu: "4", memory: 16Gi }
    limits: { memory: 16Gi }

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

## Values

| Value | Default | Purpose |
|---|---|---|
| `image.repository`, `image.tag` | `ghcr.io/formosa-ventures/arneb`, the chart's `appVersion` | The image of every pod. |
| `config` | `""` | The TOML every pod reads: `[[tables]]`, `[[catalogs]]`, `[storage]`, `[memory]`, `[auth]`. |
| `existingConfigSecret` | `""` | A Secret with the key `config.toml`, instead of `config`, for a config that holds credentials. |
| `clusterSecret.existingSecret` | `""` | The secret nodes present to each other. Generated on install and kept on upgrade when empty. |
| `logLevel` | `info,arneb::profile=warn` | `RUST_LOG` of every pod. |
| `extraEnv`, `envFrom`, `extraVolumes`, `extraVolumeMounts` | empty | Catalog passwords, TLS certificates, data directories. |
| `coordinator.state.persistence.enabled`, `.size` | `true`, `1Gi` | A volume for users and API tokens. Needs a default StorageClass, `storageClass` or `existingClaim`. |
| `coordinator.service.type` | `ClusterIP` | The Service for pgwire (5432), the Trino protocol (8080), the Web UI and `/metrics` (6432) and Flight (9090). |
| `coordinator.trino.enabled` | `true` | The Trino client protocol listener. |
| `coordinator.resources`, `worker.resources` | `{}` | Set requests and a memory limit for anything but a trial. |
| `worker.replicas` | `2` | The number of workers. |
| `worker.drainTimeoutSecs` | `120` | How long a stopping worker lets its queries finish. |
| `worker.podDisruptionBudget.enabled` | `true` | At most `maxUnavailable` (1) workers disrupted at a time. |

`helm show values oci://ghcr.io/formosa-ventures/charts/arneb` prints all of
them with their comments.

## More

- [Kubernetes guide](https://arneb.io/guide/kubernetes): what the chart
  deploys, secrets, coordinator state, restarts and upgrades.
- [Production checklist](https://arneb.io/guide/production-checklist)
- [Issues](https://github.com/formosa-ventures/arneb/issues)
