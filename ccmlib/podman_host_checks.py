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

# Seastar's epoll reactor backend, the one Scylla uses inside a container,
# allocates a linux-aio context of 1024 events for each shard.
AIO_EVENTS_PER_SHARD = 1024

AIO_MAX_NR = "/proc/sys/fs/aio-max-nr"
AIO_NR = "/proc/sys/fs/aio-nr"
GC_THRESH3 = "/proc/sys/net/ipv4/neigh/default/gc_thresh3"

DOCS = "docs/podman-network-topology.md#host-limits-for-large-clusters"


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


def needed_tools(topology, inter_rack_delay_ms, inter_dc_delay_ms, packet_loss_percent):
    """Host tools the cluster will run, given its topology and shaping.

    ``nsenter`` adds the cross-rack routes, so it's needed with more than one
    rack. ``tc`` applies the delay and loss rules, which exist only between
    racks of one DC (inter-rack delay) or between DCs (inter-DC delay, loss).
    """
    racks_per_dc = [len(racks) for racks in topology.values()]
    tools = []
    if sum(racks_per_dc) > 1:
        tools.append("nsenter")
    multi_rack_dc = any(n > 1 for n in racks_per_dc)
    multi_dc = len(racks_per_dc) > 1
    if (multi_rack_dc and inter_rack_delay_ms) or (
        multi_dc and (inter_dc_delay_ms or packet_loss_percent)
    ):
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


def check_host_tools(topology, inter_rack_delay_ms, inter_dc_delay_ms,
                     packet_loss_percent, which=shutil.which):
    """Raise if host tools this cluster will run are missing.

    Args:
        topology: ``{dc: {rack: node_count}}``.
    """
    tools = needed_tools(topology, inter_rack_delay_ms, inter_dc_delay_ms,
                         packet_loss_percent)
    missing = missing_tools(tools, which=which)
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
