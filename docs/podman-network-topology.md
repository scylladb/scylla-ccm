# Podman Network Topology for CCM

CCM supports running ScyllaDB clusters in rootless podman containers with
topology-aware network simulation. Each rack gets its own podman network, and
the host's `tc`/`netem` binaries (applied via `nsenter`) simulate realistic
latency between racks and datacenters.

## Prerequisites

- **Podman 4.0+** (rootless mode works)
- **Linux kernel with `sch_netem` module** (`modprobe sch_netem`)
- **iproute2** installed on the host (provides `ip` and `tc`; on Fedora/RHEL
  `tc` is in the separate `iproute-tc` package)
- **util-linux** installed on the host (provides `nsenter`)
- A ScyllaDB container image (e.g. `scylladb/scylla:2026.1`)
- IP forwarding enabled: `sysctl net.ipv4.ip_forward=1`
- For clusters of more than about 16 nodes, raised host limits: see
  [Host limits for large clusters](#host-limits-for-large-clusters)

`populate()` fails early if `nsenter` (needed with more than one rack) or `tc`
(needed when a delay or packet loss applies) is missing, and logs a warning
for each host limit below what the cluster needs.

### Host limits for large clusters

Two kernel limits, shared by all containers on the host, are too low by
default for large clusters:

- **`fs.aio-max-nr`** (default 65536). With Seastar's linux-aio reactor
  backend, each Scylla shard allocates 2026 Linux AIO events (1024 storage, 2
  preemption, and the 1000 network events ccm allows), so a cluster needs
  `2026 × nodes × smp`, plus whatever other processes on the host hold
  (`fs.aio-nr`). With the default 2 shards per node, 17 nodes are already over
  the default. Scylla then fails to start with
  `Could not setup Async I/O`.
- **`net.ipv4.neigh.default.gc_thresh3`** (default 1024), the size of the ARP
  (neighbour) table. Every node resolves the other nodes in its rack and the
  rack gateway, and the host resolves every node, so a cluster needs about
  `Σ n × (n + 1) + nodes` entries, `n` being each rack's node count. For
  example, 3 DCs × 3 racks × 11 nodes need 1287. Once the table is full, the
  kernel logs `neighbour: arp_cache: neighbor table overflow!`, new
  containers can't reach their peers, and nodes fail to join with errors such
  as `Failed to mark node as alive`.

To raise them until the next reboot:

```bash
sudo sysctl -w fs.aio-max-nr=1048576
sudo sysctl -w net.ipv4.neigh.default.gc_thresh1=4096 \
               net.ipv4.neigh.default.gc_thresh2=8192 \
               net.ipv4.neigh.default.gc_thresh3=16384
```

To keep them across reboots, put the same settings in a file under
`/etc/sysctl.d/`:

```bash
sudo tee /etc/sysctl.d/90-ccm-podman.conf <<'CONF'
fs.aio-max-nr = 1048576
net.ipv4.neigh.default.gc_thresh1 = 4096
net.ipv4.neigh.default.gc_thresh2 = 8192
net.ipv4.neigh.default.gc_thresh3 = 16384
CONF
sudo sysctl --system
```

These values cover about 250 nodes of 2 shards each, and about 16000
neighbour entries, e.g. 9 racks of 40 nodes.

## Architecture

```
Host (rootless podman, ip_forward=1, routes between rack bridges)
  ├── ccm-{cluster}-dc1-rac1 (<subnet_prefix>.1.0/24) — node1, node2
  ├── ccm-{cluster}-dc1-rac2 (<subnet_prefix>.2.0/24) — node3, node4
  └── ccm-{cluster}-dc2-rac1 (<subnet_prefix>.3.0/24) — node5
```

- Each rack has its own podman network with a /24 subnet
- Each node connects to its rack network only (single interface `eth0`)
- Intra-rack: bridged directly, 0 latency
- Cross-rack/DC: routed through host, `tc`/`netem` applied via `nsenter` adds per-destination delay

### IP Scheme

| Component      | IP Pattern                           |
|----------------|--------------------------------------|
| Rack subnets   | `{subnet_prefix}.{rack_idx}.0/24`      |
| Gateways       | `{subnet_prefix}.{rack_idx}.254`       |
| Node IPs       | `{subnet_prefix}.{rack_idx}.{node_offset}` |

Where `rack_idx` starts at 1 and increments globally across all DCs.
By default CCM prefers the `10.89.x.0/24` range, but if that overlaps with
existing podman networks it automatically picks another free `10.x.0.0/16`
prefix. To force a specific prefix, set `CCM_PODMAN_SUBNET_PREFIX`, for example
`CCM_PODMAN_SUBNET_PREFIX=10.123`.

### Latency Simulation

Traffic shaping uses the host's `tc`/`netem` binaries applied via `nsenter`
into each container's network namespace.  This avoids installing networking
tools inside the container image.  The host must have `tc` installed
(`iproute2`, or `iproute-tc` on Fedora/RHEL) and the kernel's `sch_netem`
module loaded.

Each container's `eth0` gets a classful `prio` qdisc with `u32` filters:

- **Band 1** (default): intra-rack traffic — no delay
- **Band 2**: inter-rack same DC — configurable (default: 1ms)
- **Band 3**: inter-DC — configurable (default: 50ms) + optional packet loss

## CPU Pinning (Optional)

When the `--pinning` flag is passed (or `pinning=True` in the Python API),
CCM assigns each node a dedicated, non-overlapping set of host CPU cores.
This is disabled by default.

### How it works

1. At `populate()` time, CCM checks: `total_nodes * smp <= host_cpu_count`.
2. If there are enough CPUs, each node gets a contiguous block of `smp` cores
   (e.g. node1 gets CPUs 0-1, node2 gets 2-3, node3 gets 4-5 for smp=2).
3. If there are **not** enough CPUs, pinning is automatically disabled with a
   warning and the cluster falls back to overprovisioned mode.

### What changes when pinning is active

| Aspect | Without pinning (default) | With pinning |
|--------|--------------------------|--------------|
| `--overprovisioned` | Always set | **Removed** |
| `--cpuset` | Not set | Set to assigned cores |
| `podman --cpuset-cpus` | Not set | Set to assigned cores |
| IO tuning | Skipped (overprovisioned) | `io_properties.yaml` generated |
| `--io-setup` | Not set | Set to `0` (skip iotune) |

The generated `io_properties.yaml` uses generous per-core values (100k IOPS,
1 GB/s bandwidth per core) to prevent Scylla from throttling I/O in
test/development environments.

### Requirements

- Host must have at least the sum of each node's `smp` CPUs available (for
  example, 6 nodes at the default `smp=1` need 6 CPUs; nodes may use
  different `smp` values, in which case each node's own value is summed)
- `smp` defaults to **1** for podman nodes (set via `node.set_smp()` or
  `SCYLLA_EXT_OPTS="--smp N"`)

## TLS and Compression

Node-to-node TLS (`cluster.enable_internode_ssl()`) and CQL client TLS
(`cluster.enable_ssl()`) work transparently with podman clusters:
`ScyllaPodmanNode.update_yaml()` copies each cert referenced in
`server_encryption_options`/`client_encryption_options` into the node's
container-visible `keys/` directory and rewrites the option to the
in-container path. `internode_compression` (`all`/`dc`/`rack`/`none`) is a
plain scylla.yaml option, no podman-specific handling needed.

```python
# Set non-SSL options *before* enable_ssl()/enable_internode_ssl() — this
# ordering is what's been tested; calling set_configuration_options()
# afterward re-runs import_config_files() on every node and hasn't been
# verified safe.
cluster.set_configuration_options(values={"internode_compression": "rack"})

generate_ssl_stores(ssl_dir)
cluster.enable_ssl(ssl_dir, require_client_auth=False)
cluster.enable_internode_ssl(ssl_dir)

cluster.start(wait_for_binary_proto=True)
```

## Usage

### CLI

Create a multi-DC cluster with podman:

```bash
# 2 DCs: DC1 has 1 rack (4 nodes), DC2 has 1 rack (1 node)
ccm create mycluster --podman-image scylladb/scylla:2026.1 \
    -n 4:1 \
    --inter-rack-delay 2 \
    --inter-dc-delay 100 \
    --packet-loss 0.1

ccm start

# Same but with CPU pinning (each node gets dedicated cores):
ccm create mycluster --podman-image scylladb/scylla:2026.1 \
    -n 4:1 \
    --inter-rack-delay 2 \
    --inter-dc-delay 100 \
    --pinning
```

The `-n` argument uses colon-separated notation for multi-DC. For multi-rack
within a DC, use the Python API.

### Python API

```python
from collections import OrderedDict
from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

cluster = ScyllaPodmanCluster(
    "/path/to/ccm",
    "mycluster",
    podman_image="scylladb/scylla:2026.1",
    inter_rack_delay_ms=1,
    inter_dc_delay_ms=50,
    packet_loss_percent=0.5,
    # pinning=True,  # uncomment to pin each node to dedicated CPU cores
)

# Multi-DC, multi-rack topology:
# DC1: RAC1 (2 nodes), RAC2 (2 nodes)
# DC2: RAC1 (1 node)
cluster.populate({"DC1": [2, 2], "DC2": [1]})
cluster.start(wait_for_binary_proto=True)

# Access node IPs from the topology
topo = cluster.network_topology
print(topo.get_node_ip("node1"))  # for example: 10.89.1.1

# Clean up
cluster.remove()
```

### Topology Argument Formats

The `populate()` method accepts several formats:

| Format | Example | Result |
|--------|---------|--------|
| `int` | `3` | 1 DC, 1 rack, 3 nodes |
| `list` | `[2, 3]` | 2 DCs, 1 rack each, 2+3 nodes |
| `dict(str→int)` | `{"DC1": 2, "DC2": 1}` | 2 DCs, 1 rack each |
| `dict(str→list)` | `{"DC1": [2, 2], "DC2": [1]}` | DC1: 2 racks, DC2: 1 rack |
| `dict(str→dict)` | `{"DC1": {"R1": 2, "R2": 2}}` | Explicit rack names |

## Class Hierarchy

```
Cluster → ScyllaCluster → ScyllaPodmanCluster
Node    → ScyllaNode    → ScyllaPodmanNode
```

Key classes:

- `PodmanNetworkTopology` — manages subnet allocation, IP assignment, route
  calculation, and tc command generation
- `ScyllaPodmanCluster` — overrides `populate()`, `create_node()`,
  `get_node_ip()`, `remove()`, `_update_config()`
- `ScyllaPodmanNode` — overrides container lifecycle, service management,
  tool execution; handles route setup and tc application

## Cluster Configuration Persistence

Podman clusters save their state to `cluster.conf` with these keys:

- `docker_image` — the container image (same key as Docker clusters)
- `pinning` — whether CPU pinning is enabled (default: `false`)
- `network_topology` — serialized topology including rack assignments, delays,
  and packet loss settings

The `ClusterFactory.load()` method detects the presence of `network_topology`
in `cluster.conf` to distinguish a podman/topology cluster from a plain Docker
one, and restores the full `ScyllaPodmanCluster` with its network topology.

## Running Tests

Unit tests (no podman required):

```bash
pytest tests/test_scylla_podman_cluster.py::TestPodmanNetworkTopology -v
```

Integration tests (require podman and a ScyllaDB image):

```bash
export SCYLLA_PODMAN_IMAGE=scylladb/scylla:2026.1
pytest tests/test_scylla_podman_cluster.py -v -m network_topology
```

## Differences from Docker Support

| Feature | Docker (broken) | Podman |
|---------|----------------|--------|
| Runtime | Docker | Podman (rootless) |
| Network | Single flat network | Per-rack networks |
| Latency sim | None | tc/netem via nsenter from host |
| Multi-DC | Not topology-aware | Full DC/rack topology |
| Status | Broken in master | Active |

## Example: 2 DCs x 3 AZs

A realistic deployment with 2 datacenters, 3 availability zones (racks) per DC,
1 node per AZ, and configurable inter-AZ/inter-DC latency:

```
Host (rootless podman)
  ├── ccm-mycluster-dc1-az1 (<subnet_prefix>.1.0/24) — node1
  ├── ccm-mycluster-dc1-az2 (<subnet_prefix>.2.0/24) — node2
  ├── ccm-mycluster-dc1-az3 (<subnet_prefix>.3.0/24) — node3
  ├── ccm-mycluster-dc2-az1 (<subnet_prefix>.4.0/24) — node4
  ├── ccm-mycluster-dc2-az2 (<subnet_prefix>.5.0/24) — node5
  └── ccm-mycluster-dc2-az3 (<subnet_prefix>.6.0/24) — node6
```

### Python API

```python
from collections import OrderedDict
from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

cluster = ScyllaPodmanCluster(
    "/path/to/ccm",
    "mycluster",
    podman_image="scylladb/scylla:2026.1",
    inter_rack_delay_ms=1,    # 1ms one-way (~2ms RTT) between AZs in the same DC
    inter_dc_delay_ms=40,     # 40ms one-way (~80ms RTT) between DCs
    packet_loss_percent=0.0,
)

# 2 DCs, 3 AZs each, 1 node per AZ
cluster.populate({
    "DC1": {"AZ1": 1, "AZ2": 1, "AZ3": 1},
    "DC2": {"AZ1": 1, "AZ2": 1, "AZ3": 1},
})

cluster.start(wait_for_binary_proto=True)

# Node IPs:
topo = cluster.network_topology
print(topo.get_node_ip("node1"))  # for example: 10.89.1.1 (DC1/AZ1)
print(topo.get_node_ip("node4"))  # for example: 10.89.4.1 (DC2/AZ1)

# CQL client contact points
print([n.network_interfaces["binary"][0] for n in cluster.nodelist()])

# Latency from DC1/AZ1 to DC1/AZ2: ~1ms (inter-rack same DC)
# Latency from DC1/AZ1 to DC2/AZ1: ~40ms (inter-DC)

cluster.remove()
```

### Connecting a CQL Driver

With rootless podman, the node IPs live in podman's rootless network namespace and
are **not reachable from the host** (`No route to host`). ccm itself never connects
from the host: nodetool, cqlsh and REST calls run inside the containers. Run a CQL
driver (e.g., `scylla-driver`) inside that namespace instead:

```bash
podman unshare --rootless-netns python my_client.py
```

where `my_client.py` uses the node IPs from the topology:

```python
from cassandra.cluster import Cluster as CQLCluster
from cassandra.policies import DCAwareRoundRobinPolicy

contact_points = [n.network_interfaces["binary"][0] for n in cluster.nodelist()]
cql = CQLCluster(
    contact_points=contact_points,
    port=9042,
    load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="DC1"),
)
session = cql.connect()

session.execute("""
    CREATE KEYSPACE IF NOT EXISTS test_ks
    WITH replication = {
        'class': 'NetworkTopologyStrategy',
        'DC1': 3, 'DC2': 3
    }
""")
session.execute("USE test_ks")
session.execute("CREATE TABLE IF NOT EXISTS test (k int PRIMARY KEY, v text)")
session.execute("INSERT INTO test (k, v) VALUES (1, 'hello')")
print(session.execute("SELECT * FROM test").one())

session.shutdown()
cql.shutdown()
```

### tc rules applied (via nsenter) to node1 (DC1/AZ1)

```
# Root: prio qdisc, all traffic defaults to band 1 (no delay)
tc qdisc add dev eth0 root handle 1: prio bands 4 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0

# Band 2: inter-AZ same DC (1ms delay)
tc qdisc add dev eth0 parent 1:2 handle 20: netem delay 1ms
tc filter add dev eth0 parent 1:0 protocol ip u32 match ip dst 10.89.2.0/24 flowid 1:2
tc filter add dev eth0 parent 1:0 protocol ip u32 match ip dst 10.89.3.0/24 flowid 1:2

# Band 3: inter-DC (40ms delay)
tc qdisc add dev eth0 parent 1:3 handle 30: netem delay 40ms
tc filter add dev eth0 parent 1:0 protocol ip u32 match ip dst 10.89.4.0/24 flowid 1:3
tc filter add dev eth0 parent 1:0 protocol ip u32 match ip dst 10.89.5.0/24 flowid 1:3
tc filter add dev eth0 parent 1:0 protocol ip u32 match ip dst 10.89.6.0/24 flowid 1:3
```


### nodetool status output (2 DC x 3 AZ, scylladb/scylla:2026.1)

```
Datacenter: dc1
===============
Status=Up/Down/eXcluded
|/ State=Normal/Leaving/Joining/Moving
-- Address   Load      Tokens Owns Host ID                              Rack
UN 10.89.1.1 338.62 KB 1      ?    31dcc8a7-b63d-4b7e-8cc0-ebde48abc56c az1
UN 10.89.2.1 347.41 KB 1      ?    a663710c-8f2c-44ef-a116-48f973e29417 az2
UN 10.89.3.1 366.19 KB 1      ?    fa8b8a5d-1dbc-4eed-a283-c5f00a5b464c az3
Datacenter: dc2
===============
Status=Up/Down/eXcluded
|/ State=Normal/Leaving/Joining/Moving
-- Address   Load      Tokens Owns Host ID                              Rack
UN 10.89.4.1 421.56 KB 1      ?    1c1a314f-b2ca-4934-9058-f95e678086a3 az1
UN 10.89.5.1 307.51 KB 1      ?    78c91881-80c5-4212-973b-aeb0ebb3c43e az2
UN 10.89.6.1 330.97 KB 1      ?    34414cd8-57c2-4857-884b-048491d4b2c9 az3
```

Each node is UN (Up/Normal) with its own IP on the corresponding rack subnet:

| Node  | DC  | Rack | IP        | Subnet        |
|-------|-----|------|-----------|---------------|
| node1 | dc1 | az1  | 10.89.1.1 | 10.89.1.0/24  |
| node2 | dc1 | az2  | 10.89.2.1 | 10.89.2.0/24  |
| node3 | dc1 | az3  | 10.89.3.1 | 10.89.3.0/24  |
| node4 | dc2 | az1  | 10.89.4.1 | 10.89.4.0/24  |
| node5 | dc2 | az2  | 10.89.5.1 | 10.89.5.0/24  |
| node6 | dc2 | az3  | 10.89.6.1 | 10.89.6.0/24  |
