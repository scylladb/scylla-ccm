"""Host prerequisite checks for podman clusters.

Missing host tools fail ``populate()`` before any network or container is
created. Host
limits that are too low for the cluster are logged as warnings: they don't
fail every cluster, but large ones fail late and with misleading errors
(e.g. nodes that can't be marked alive when the ARP table is full).
"""
import logging
import shutil

LOGGER = logging.getLogger("ccm")

# Seastar's linux-aio reactor backend (the one seen in containers) allocates per
# shard 1024 storage + 2 preemption + network events, ccm capping network at 1000.
AIO_EVENTS_PER_SHARD = 1024 + 2 + 1000

AIO_MAX_NR = "/proc/sys/fs/aio-max-nr"
AIO_NR = "/proc/sys/fs/aio-nr"
GC_THRESH3 = "/proc/sys/net/ipv4/neigh/default/gc_thresh3"

# ccm usually runs installed, so point at the docs online rather than a repo path.
DOCS = ("https://github.com/scylladb/scylla-ccm/blob/master/docs/"
        "podman-network-topology.md#host-limits-for-large-clusters")


def _read_int(path):
    try:
        with open(path) as f:
            return int(f.read().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def required_aio_events(total_shards):
    """aio events the cluster's Scylla processes allocate together."""
    return total_shards * AIO_EVENTS_PER_SHARD


def required_neighbour_entries(rack_sizes):
    """ARP entries the cluster needs in the host's neighbour table.

    The table is shared by all network namespaces. Each node resolves the
    other nodes on its rack's bridge and the rack gateway, and the host side
    of each bridge resolves every node on it.
    """
    return sum(n * (n + 1) for n in rack_sizes) + sum(rack_sizes)


def needed_tools(network_topology):
    """Host tools the cluster will run, asked of the ``PodmanNetworkTopology`` itself.

    ``nsenter`` adds the cross-rack routes; ``tc`` applies the delay and loss rules.
    """
    nodes = network_topology.node_assignments
    tools = []
    if any(network_topology.get_routes_for_node(n) for n in nodes):
        tools.append("nsenter")
    if any(network_topology.build_tc_commands(n) for n in nodes):
        tools.append("tc")
    return tools


def missing_tools(tools, which=shutil.which):
    return [tool for tool in tools if which(tool) is None]


def limit_warnings(rack_sizes, total_shards, read_int=_read_int):
    """Warnings for host limits that are too low for this cluster."""
    warnings = []

    aio_max = read_int(AIO_MAX_NR)
    aio_used = read_int(AIO_NR) or 0
    aio_needed = required_aio_events(total_shards)
    if aio_max is not None and aio_max - aio_used < aio_needed:
        warnings.append(
            f"fs.aio-max-nr is {aio_max} with {aio_used} in use, but the cluster's "
            f"{total_shards} shards need {aio_needed}: Scylla will fail to start "
            f"('Could not setup Async I/O'). Raise it, e.g. "
            f"'sudo sysctl -w fs.aio-max-nr={max(1048576, 2 * aio_needed)}'."
        )

    thresh3 = read_int(GC_THRESH3)
    entries = required_neighbour_entries(rack_sizes)
    if thresh3 is not None and thresh3 < entries:
        warnings.append(
            f"net.ipv4.neigh.default.gc_thresh3 is {thresh3}, but the cluster needs "
            f"about {entries} neighbour entries: once the table is full, nodes can't "
            f"reach their peers (kernel log: 'neighbor table overflow') and fail to "
            f"join. Raise gc_thresh1/2/3, e.g. to "
            f"{_neigh_suggestion(entries)}."
        )

    if warnings:
        warnings.append(f"See {DOCS}.")
    return warnings


def _neigh_suggestion(entries):
    # Keep the kernel's 1:2:4 ratio between the thresholds, with headroom.
    thresh3 = max(16384, _next_power_of_two(2 * entries))
    return f"{thresh3 // 4}/{thresh3 // 2}/{thresh3}"


def _next_power_of_two(n):
    return 1 << (n - 1).bit_length()


def check_host_tools(network_topology, which=shutil.which):
    """Raise if host tools this cluster will run are missing."""
    missing = missing_tools(needed_tools(network_topology), which=which)
    if missing:
        raise RuntimeError(
            f"Host tools needed for this podman cluster are missing: "
            f"{', '.join(missing)}. 'nsenter' comes from util-linux, 'tc' from "
            f"iproute2 (the iproute-tc package on Fedora/RHEL). See {DOCS}."
        )


def warn_host_limits(topology, total_shards, read_int=_read_int):
    """Log a warning for each host limit that is too low for this cluster.

    Args:
        topology: ``{dc: {rack: node_count}}``.
        total_shards: shards of all the cluster's nodes together.
    """
    rack_sizes = [n for racks in topology.values() for n in racks.values()]
    for warning in limit_warnings(rack_sizes, total_shards, read_int=read_int):
        LOGGER.warning(warning)
