# Integrated Monitoring Stack

CCM can start and maintain a monitoring stack (Prometheus, Grafana, Alertmanager)
alongside the cluster it manages. When a cluster undergoes topology changes
(add node, remove node, decommission, start, stop), the monitoring stack's
scrape targets are kept in sync.

## Prerequisites

- **Docker** (or podman for podman clusters) — CCM runs Prometheus, Grafana, and
  Alertmanager as containers with `--net=host` (see below for podman clusters).
- **scylla-monitoring checkout** (optional) — a local clone of the
  [scylla-monitoring](https://github.com/scylladb/scylla-monitoring) repository,
  only needed for importing pre-built Grafana dashboards. Basic monitoring
  (Prometheus + Grafana with datasource) works without it.

## Two Modes of Operation

### Automatic mode

Enabled at cluster creation time with `--monitoring`, or on an existing cluster
with `ccm monitoring enable`. Once set, **every** operation that changes node
topology automatically updates the monitoring stack's targets. The flag is
persisted in `cluster.conf` so all future operations honour it.

```bash
ccm create mycluster --scylla -n 3 -v release:2024.2 --monitoring -s
# monitoring starts automatically with the cluster

ccm add node4 --scylla        # targets updated automatically
ccm node4 start               # targets updated automatically
ccm node2 stop                # targets updated automatically
ccm stop                      # monitoring stops automatically
ccm start                     # monitoring restarts automatically
```

The flag can also be toggled on an existing cluster:

```bash
ccm monitoring enable          # sets the flag, starts monitoring, syncs targets
ccm add node5 --scylla         # from now on, auto-updates

ccm monitoring disable         # clears the flag, stops monitoring
```

### Manual mode

The default — no monitoring unless explicitly requested. Start and sync on
demand; no automatic updates happen on topology changes.

```bash
ccm create mycluster --scylla -n 3 -v release:2024.2 -s
# ... some time later ...
ccm monitoring start           # starts monitoring, syncs current state
ccm add node4 --scylla         # monitoring is NOT updated
ccm monitoring sync            # manually refresh targets
ccm monitoring stop            # stops monitoring
```

## Multiple Simultaneous Clusters

When running multiple clusters with monitoring, each cluster automatically gets
unique ports based on its cluster ID to avoid conflicts:

```bash
ccm create cluster-a --scylla -n 3 --id 0 --monitoring -v release:2024.2 -s
# Grafana: 3000, Prometheus: 9090, Alertmanager: 9093

ccm create cluster-b --scylla -n 3 --id 1 --monitoring -v release:2024.2 -s
# Grafana: 3010, Prometheus: 9101, Alertmanager: 9103
```

Port assignment formula: `base_port + cluster_id * 10`, skipping 9100
(node_exporter) and 9180 (Scylla metrics) by one. Explicit
`--grafana-port` / `--prometheus-port` / `--alertmanager-port` flags override
the auto-assigned values.

## Environment Variables

| Variable | Description |
|---|---|
| `CCM_MONITORING` | When non-empty and not `0`, every newly created cluster behaves as if `--monitoring` was passed. Equivalent to `ccm create ... --monitoring`. Example: `export CCM_MONITORING=1`. |
| `SCYLLA_MONITORING_DIR` | Path to the scylla-monitoring checkout. Used for importing dashboards into Grafana. Not required for basic monitoring. |
| `CCM_MONITORING_GRAFANA_ANON_ROLE` | Role of anonymous Grafana users (default `Viewer`). Set to `Editor` or `Admin` to edit dashboards or datasources without logging in. |

## CLI Reference

### `ccm create` flags

| Flag | Description |
|---|---|
| `--monitoring` | Enable automatic monitoring for this cluster. |
| `--monitoring-dir=PATH` | Path to scylla-monitoring checkout (for dashboards). |
| `--grafana-port=PORT` | Grafana port (default: auto from cluster ID). |
| `--prometheus-port=PORT` | Prometheus port (default: auto from cluster ID). |
| `--alertmanager-port=PORT` | Alertmanager port (default: auto from cluster ID). |

### `ccm monitoring` subcommands

| Subcommand | Description |
|---|---|
| `start` | Start the monitoring stack for the current cluster (manual mode). Blocks until Prometheus and Grafana are healthy. |
| `stop` | Stop the monitoring stack. |
| `enable` | Set automatic mode, persist the flag, start monitoring if the cluster is running, and sync targets. |
| `disable` | Unset automatic mode and stop monitoring. |
| `sync` | Force-regenerate Prometheus targets from current cluster state. Requires monitoring to be running. |
| `status` | Show whether automatic mode is enabled, whether the stack is running, URLs, and target count. |

All subcommands accept `--monitoring-dir`, `--grafana-port`, `--prometheus-port`,
and `--alertmanager-port` overrides.

## How It Works

### Container management

CCM manages Docker containers directly using `docker run` with `--net=host`:

- **Prometheus** (`prom/prometheus`): listens on `--web.listen-address=:{port}`,
  reads targets from a bind-mounted `scylla_servers.yml`
- **Grafana** (`grafana/grafana`): configured via `GF_SERVER_HTTP_PORT` env var,
  with provisioned Prometheus datasource
- **Alertmanager** (`prom/alertmanager`): listens on `--web.listen-address=:{port}`

Container naming: `ccm-{cluster_name}-{hash}-{service}`, where `{hash}` is a short
hash of the cluster's absolute path (e.g., `ccm-mycluster-1a2b3c4d-prometheus`).
Host networking is required because CCM nodes bind to `127.0.0.x` loopback
addresses, which are unreachable from Docker bridge networks.

For podman clusters, node IPs live on podman networks that the host cannot reach
under rootless podman. Prometheus therefore runs on podman's default `podman`
network, publishes its port to the bind address, and joins every cluster
network (racks added later are connected on the next target update). Grafana
and Alertmanager stay on the host network.

### Target generation

CCM generates a `scylla_servers.yml` file in the Prometheus `file_sd_configs`
format. Prometheus watches this file and automatically reloads targets when it
changes — no container restart or API call needed.

Targets are grouped by datacenter:

```json
[
  {
    "targets": ["127.0.0.1:9180", "127.0.0.2:9180"],
    "labels": {"cluster": "mycluster", "dc": "dc1"}
  },
  {
    "targets": ["127.0.0.3:9180"],
    "labels": {"cluster": "mycluster", "dc": "dc2"}
  }
]
```

Only nodes with status **UP** or **DECOMMISSIONED** (still running, still
scrapeable) are included. **DOWN** and **UNINITIALIZED** nodes are excluded.

### Prometheus configuration

CCM generates a minimal `prometheus.yml` with a single `scylla` scrape job that:
- Uses `file_sd_configs` to watch `scylla_servers.yml`
- Scrapes each node at `<address>:<prometheus_port>` (the node's Scylla option, default 9180)
- Sets `scrape_interval` and `evaluation_interval` to 20s

### Grafana provisioning

CCM generates a Grafana provisioning config that:
- Configures Prometheus as the default datasource pointing to `127.0.0.1:{prometheus_port}`
- Enables anonymous access as Viewer; set `CCM_MONITORING_GRAFANA_ANON_ROLE` (e.g. `Editor`, `Admin`) to grant more
- Optionally mounts dashboards from a scylla-monitoring checkout

### Network exposure and pinned versions

- The stack listens (or, for podman clusters, publishes Prometheus) on `127.0.0.1` only. Set
  `CCM_MONITORING_BIND_ADDRESS=0.0.0.0` to expose it. Anonymous Grafana is Viewer on any bind address, since
  loopback is shared by every local user; `CCM_MONITORING_GRAFANA_ANON_ROLE=Admin` opts in to more.
- The Grafana login form and basic auth are disabled, so the default `admin`/`admin` account is unusable:
  everyone, including API clients, is anonymous with the configured role.
- `ccm remove --keep-monitoring` keeps a running stack, renamed with a `-kept-<timestamp>` suffix.
  `ccm stop` always stops the stack, so stop-then-remove keeps only its data directory.
- Images are pinned to the versions scylla-monitoring pins:
  `prom/prometheus:v3.14.0`, `grafana/grafana:13.2.2`, `prom/alertmanager:v0.34.1`.
- The auto-cloned scylla-monitoring checkout (`~/.ccm/.scylla-monitoring`) is pinned to a commit
  (`SCYLLA_MONITORING_COMMIT` in `ccmlib/scylla_monitoring.py`); dashboards are
  built for the cluster's `major.minor` Scylla version, or `master` if unknown.
- Generating real dashboards needs `pyyaml` (`pip install ccm[monitoring]`);
  otherwise the built-in overview dashboard is used.
- Decommissioned nodes are dropped from the scrape targets.

### Topology change hooks

In automatic mode, a lightweight hook (`_notify_topology_change()`) fires after
every topology mutation:

| Operation | When hook fires |
|---|---|
| `cluster.start()` | After all nodes are UP |
| `cluster.stop()` | Monitoring stopped before nodes shut down |
| `node.start()` | After the node is UP |
| `node.stop()` | After the node is DOWN |
| `cluster.add(node)` | After the node is registered |
| `cluster.remove(node)` | After the node is removed |
| `node.decommission()` | After decommission completes |

The hook is a no-op when automatic mode is disabled or monitoring is not running.

### Configuration persistence

Monitoring settings are stored in the existing `cluster.conf` YAML file:

```yaml
monitoring_enabled: true
monitoring_dir: /path/to/scylla-monitoring
grafana_port: 3000
prometheus_port: 9090
alertmanager_port: 9093
```

On `ClusterFactory.load()`, these fields are restored. The monitoring stack
itself is **not** auto-started on load — it starts when `cluster.start()` is
called (if `monitoring_enabled` is true) or when the user runs
`ccm monitoring start`.

### Directory structure

```
~/.ccm/<cluster>/
├── cluster.conf                          # monitoring_enabled, ports, etc.
├── node1/
├── node2/
└── monitoring/                           # created on first monitoring start
    ├── prometheus/
    │   ├── prometheus.yml                # auto-generated Prometheus config
    │   └── targets/
    │       └── scylla_servers.yml        # auto-generated, watched by Prometheus
    ├── grafana/
    │   └── provisioning/
    │       └── datasources/
    │           └── prometheus.yml        # auto-generated Grafana datasource
    └── data/
        └── prometheus_data/              # persistent Prometheus TSDB data
```

## Programmatic Usage

```python
from ccmlib.scylla_cluster import ScyllaCluster
from ccmlib.scylla_monitoring import MonitoringStack

# Create cluster with monitoring enabled
cluster = ScyllaCluster('.', 'test', version='release:2024.2')
cluster.monitoring_enabled = True
cluster.populate(3).start()
# monitoring is now running, targets auto-update

# Or start monitoring manually (no scylla-monitoring checkout needed)
stack = MonitoringStack(cluster)
stack.start()                 # blocks until healthy
print(stack.grafana_url())    # http://127.0.0.1:3000
print(stack.prometheus_url()) # http://127.0.0.1:9090

# With custom ports for multi-cluster setups
ports = MonitoringStack.default_ports(cluster_id=1)
stack = MonitoringStack(cluster, **ports)
stack.start()
print(stack.grafana_url())    # http://127.0.0.1:3010

# After topology changes, sync manually
stack.update_targets()

# Stop
stack.stop()
```

## Edge Cases

- **Port conflicts**: Ports are auto-assigned from cluster ID. Use explicit
  `--grafana-port` / `--prometheus-port` / `--alertmanager-port` to override.
- **Multiple clusters**: Each cluster's containers are named
  `ccm-{cluster_name}-{hash}-{service}` (hash of the cluster path), preventing
  conflicts, even between same-named clusters in different ccm directories.
- **Docker not available**: `docker run` fails with a clear error.
- **Prometheus scraping delay**: After targets are written, Prometheus discovers
  them within seconds but the first scrape may take up to `scrape_interval`
  (default 20s).
- **Cluster loaded from disk**: `monitoring_enabled` and ports are restored,
  but monitoring is not auto-started until `cluster.start()` or
  `ccm monitoring start`. If containers from a previous session are still
  running, `ccm monitoring status` detects and reconnects them.
- **Monitoring failures in automatic mode**: Logged as warnings, never fail the
  cluster operation. Monitoring is auxiliary.
- **scylla-monitoring dir not required**: Basic monitoring works without a
  scylla-monitoring checkout. The checkout is only needed for importing
  pre-built Grafana dashboards.
