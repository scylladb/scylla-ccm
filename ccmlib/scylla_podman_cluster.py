# ccm podman-based scylla cluster with network topology support

import concurrent.futures
import ipaddress
import hashlib
import json
import logging
import os
import re
import shlex
import signal
import threading
import time
import uuid
import warnings
from collections import OrderedDict
from multiprocessing import cpu_count as host_cpu_count
from shutil import copy2, copyfile
from subprocess import run, PIPE

from ruamel.yaml import YAML

from ccmlib import common
from ccmlib.container_client import (
    ContainerClientError,
    ContainerLogManager,
    PodmanClient,
)
from ccmlib.node import (
    NodeError,
    Status,
    TimeoutError,
)
from ccmlib.scylla_cluster import ScyllaCluster
from ccmlib.scylla_node import ScyllaNode
from ccmlib.utils.version import parse_version

LOGGER = logging.getLogger("ccm")

_PODMAN_CLIENT = None
_PODMAN_CLIENT_LOCK = threading.Lock()


def _get_podman_client():
    """Return a process-wide singleton PodmanClient.

    All podman container/network operations go through this shared
    `ContainerClient` instead of ad-hoc subprocess calls, so the low-level
    runtime code isn't duplicated between the Docker and Podman clusters.

    Double-checked locking since concurrent node starts race here; harmless
    (PodmanClient is stateless) but wastes a `podman version` call per race.
    """
    global _PODMAN_CLIENT
    if _PODMAN_CLIENT is None:
        with _PODMAN_CLIENT_LOCK:
            if _PODMAN_CLIENT is None:
                _PODMAN_CLIENT = PodmanClient()
    return _PODMAN_CLIENT

# Subnet allocation scheme:
#   Rack networks:  10.{prefix_octet}.{rack_idx}.0/24  (rack_idx starts at 1)
#   Gateway for each rack network: 10.{prefix_octet}.{rack_idx}.254
#   Node IPs within a rack: 10.{prefix_octet}.{rack_idx}.{node_idx}
DEFAULT_RACK_SUBNET_PREFIX = "10.89"
RACK_GATEWAY_HOST = 254
SUBNET_PREFIX_ENV = "CCM_PODMAN_SUBNET_PREFIX"
CONTAINER_NET_INTERFACE = os.environ.get("CCM_PODMAN_NET_INTERFACE", "eth0")


def _net_interface():
    # Validated at use, not import: it ends up in shell commands, but non-podman ccm must not break on it.
    if not re.fullmatch(r"[a-zA-Z0-9._-]{1,15}", CONTAINER_NET_INTERFACE):
        raise ValueError(
            f"Invalid CCM_PODMAN_NET_INTERFACE value {CONTAINER_NET_INTERFACE!r}: "
            "must be 1-15 alphanumeric, dot, hyphen, or underscore characters"
        )
    return CONTAINER_NET_INTERFACE


PODMAN_RESOURCE_OWNER_LABEL = "org.scylladb.ccm-owner-pid"
# Set by test suites (see tests/conftest.py) to mark every container/network
# they create as belonging to a test session. This lets test-session cleanup
# scope itself to resources it (or a previous test session) actually created,
# instead of pruning any dead-owner-PID "ccm-"-named resource on the host --
# which would also catch containers from a normal interactive
# `ccm create ... -s` CLI invocation (whose creating process exits right
# after startup while the cluster keeps running).
PODMAN_TEST_SESSION_LABEL = "org.scylladb.ccm-test-session"
PODMAN_TEST_SESSION_ENV = "CCM_PODMAN_TEST_SESSION"
BUSYBOX_IMAGE = os.environ.get("CCM_PODMAN_BUSYBOX_IMAGE", "docker.io/busybox")
_IMAGE_RUNTIME_USER_CACHE = {}
_RUNNING_CONTAINER_STATES = frozenset(("running", "created", "paused"))


_ARGS_HASH_LABEL = "org.scylladb.ccm-args-hash"
# Python's tempfile probe in unrelabeled host /tmp is SELinux-denied and leaves
# undeletable files there.
_CONTAINER_ENV = {"TMPDIR": "/var/tmp"}
_NODE_CONF_LOCK = threading.Lock()


def _resource_labels():
    """Return the labels applied to every container/network CCM creates.

    Always includes the owning-PID label. When running under a test session
    (``CCM_PODMAN_TEST_SESSION`` set -- see tests/conftest.py), also tags the
    resource so test-session cleanup can be scoped to test-created resources.
    """
    labels = {PODMAN_RESOURCE_OWNER_LABEL: str(os.getpid())}
    test_session = os.environ.get(PODMAN_TEST_SESSION_ENV)
    if test_session:
        labels[PODMAN_TEST_SESSION_LABEL] = test_session
    return labels


def _busybox_chmod(host_path, container_path, permissions, description="busybox chmod"):
    """Run busybox chmod inside podman, logging a warning on failure."""
    client = _get_podman_client()
    try:
        client.run_container(
            image=BUSYBOX_IMAGE,
            name=f"ccm-chmod-{uuid.uuid4().hex[:12]}",
            volumes={host_path: container_path},
            command=["chmod", "-R", permissions, container_path],
            detach=False,
            remove=True,
        )
    except ContainerClientError as exc:
        LOGGER.warning("%s on %s failed: %s", description, host_path, exc)


def _extract_image_conf(image, dest_dir):
    """Extract /etc/scylla from *image* into *dest_dir* using a throw-away container.

    This is a one-time-per-cluster operation. All nodes share the same base
    image so the extracted config is identical for every node.  The cluster
    caches the result in ``_image_conf_cache/`` and each node copies from
    there, avoiding O(N) container spawns during ``populate()``.
    """
    os.makedirs(dest_dir, exist_ok=True)
    client = _get_podman_client()
    try:
        container_id = client.run_container(
            image=image,
            name=f"ccm-extract-conf-{uuid.uuid4().hex[:12]}",
            labels=_resource_labels(),
            command=["tail", "-f", "/dev/null"],
        )
    except ContainerClientError as exc:
        raise RuntimeError(
            f"Failed to start temp container for config extraction: {exc}"
        )
    try:
        try:
            tar_bytes = client.copy_from_container(container_id, "/etc/scylla/")
        except ContainerClientError as exc:
            raise RuntimeError(
                f"Failed to copy /etc/scylla from {image} (container {container_id}): {exc}"
            )
        tar_res = run(
            ["tar", "--skip-old-files", "-x", "--strip-components=1", "-C", dest_dir],
            input=tar_bytes,
            stderr=PIPE,
        )
        if tar_res.returncode != 0:
            stderr_text = tar_res.stderr.decode("utf-8", errors="replace") if isinstance(tar_res.stderr, bytes) else tar_res.stderr
            raise RuntimeError(
                f"Failed to extract scylla config from {image}: {stderr_text}"
            )
    finally:
        client.remove_container(container_id, force=True)

    # Belt-and-suspenders: verify the sentinel was written.  Guards against
    # silent edge cases (e.g. the image has no /etc/scylla/scylla.yaml) that
    # would leave the cache empty and cause every subsequent node to re-enter
    # the extraction path, silently regressing to O(N) container spawns.
    yaml_sentinel = os.path.join(dest_dir, "scylla.yaml")
    if not os.path.exists(yaml_sentinel):
        raise RuntimeError(
            f"Config extraction from {image} succeeded but scylla.yaml was not "
            f"found in {dest_dir}; the image may be missing /etc/scylla/scylla.yaml"
        )


def _copy_conf_dir(src_dir, dst_dir):
    """Copy files from *src_dir* into *dst_dir*, skipping files that already exist.

    Copies regular files and recurses into subdirectories.  Symlinks (valid or
    dangling) are recreated as symlinks at the destination — they are not
    dereferenced — matching ``tar``'s default behaviour.  Files already present
    at the destination are skipped (``tar --skip-old-files`` semantics).
    """
    os.makedirs(dst_dir, exist_ok=True)
    for item in os.listdir(src_dir):
        src = os.path.join(src_dir, item)
        dst = os.path.join(dst_dir, item)
        if os.path.islink(src):
            target = os.readlink(src)
            # host-side writes would follow absolute/escaping image links to host files
            if os.path.isabs(target) or ".." in target.split(os.sep):
                LOGGER.warning("Skipping image config symlink %s -> %s", src, target)
            # lexists: a pre-existing broken symlink at dst counts as present
            elif not os.path.lexists(dst):
                os.symlink(target, dst)
        elif os.path.isdir(src):
            _copy_conf_dir(src, dst)
        elif not os.path.exists(dst):
            copy2(src, dst)


def _sanitize_podman_name(name):
    """Return a podman-safe name component with a stable fallback."""

    original = str(name)
    sanitized = re.sub(r"-+", "-", re.sub(r"[^a-z0-9-]", "-", original.lower())).strip(
        "-"
    )
    if sanitized:
        return sanitized
    return f"unnamed-{hashlib.sha1(original.encode('utf-8'), usedforsecurity=False).hexdigest()[:8]}"


def _pid_is_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _resource_owner_pid(labels):
    if not isinstance(labels, dict):
        return None
    owner_pid = labels.get(PODMAN_RESOURCE_OWNER_LABEL)
    if owner_pid is None:
        return None
    try:
        return int(owner_pid)
    except (TypeError, ValueError):
        return None


def _inspect_container(name_or_id):
    return _get_podman_client().inspect_container(name_or_id)


def _inspect_network(name):
    return _get_podman_client().inspect_network(name)


def _container_owner_labels(container_info):
    if not isinstance(container_info, dict):
        return {}
    config = container_info.get("Config", {})
    if not isinstance(config, dict):
        return {}
    labels = config.get("Labels", {})
    return labels if isinstance(labels, dict) else {}


def _network_owner_labels(network_info):
    if not isinstance(network_info, dict):
        return {}
    labels = network_info.get("labels", {})
    return labels if isinstance(labels, dict) else {}


def _network_attached_container_names(network_info):
    if not isinstance(network_info, dict):
        return set()
    containers = network_info.get("containers", {})
    if not isinstance(containers, dict):
        return set()
    return {
        details.get("name")
        for details in containers.values()
        if isinstance(details, dict) and details.get("name")
    }


def _remove_named_container_if_safe(
    container_name,
    allow_reuse_current_running=False,
    allow_remove_current_running=False,
    own_mount=None,
):
    """Safely handle an existing deterministic-name container.

    Returns the inspected container info when ``allow_reuse_current_running`` is
    True and a current-process running container is reused. Otherwise returns
    ``None`` after removing a stale container or when no container exists.
    """
    container_info = _inspect_container(container_name)
    if container_info is None:
        return None

    owner_pid = _resource_owner_pid(_container_owner_labels(container_info))
    state = container_info.get("State", {}).get("Status", "unknown")
    is_running = state in _RUNNING_CONTAINER_STATES
    if owner_pid is None:
        raise RuntimeError(
            f"Refusing to remove existing container {container_name}: "
            f"missing {PODMAN_RESOURCE_OWNER_LABEL} label"
        )
    owned_by_current = owner_pid == os.getpid()
    # A bind mount of the node's own conf dir proves it is ours whatever PID created it.
    if own_mount and not owned_by_current:
        want = os.path.realpath(own_mount)
        owned_by_current = any(
            os.path.realpath(m.get("Source") or "") == want
            for m in container_info.get("Mounts") or []
        )
    # Never remove a running container based on creator-PID liveness alone:
    # a "ccm create -s" process legitimately exits right after starting the
    # daemon, leaving a live container owned by an already-dead PID.
    if is_running and not owned_by_current:
        raise RuntimeError(
            f"Refusing to remove running container {container_name}: "
            f"owned by process {owner_pid} and currently running"
        )
    if owned_by_current and is_running:
        if allow_reuse_current_running and state == "running":
            return container_info
        # a paused/created container can't run scylla via exec; the reuse caller recreates it
        if not (allow_remove_current_running or allow_reuse_current_running):
            raise RuntimeError(
                f"Refusing to remove existing running container {container_name}: "
                "it is already owned by this process"
            )

    try:
        _get_podman_client().remove_container(
            container_name, force=True, volumes=True, check=True
        )
    except ContainerClientError as exc:
        raise RuntimeError(
            f"Failed to remove existing container {container_name}: {exc}"
        )
    return None


class PodmanProcess:
    """A lightweight adapter that mimics subprocess.Popen for podman containers.

    The parent ScyllaNode.start() expects _start_scylla() to return a Popen-like
    object with a .pid attribute. This adapter wraps a podman container ID to
    satisfy that interface.

    ``poll()`` checks liveness via ``/proc/<host_pid>`` after resolving the
    container's host PID once on the first throttled call.  This avoids any
    ``podman`` subprocess calls during hot polling (which previously caused
    ~75k ``podman inspect`` processes / ~3400 s of CPU for a 45-node cluster
    and contended the podman database lock under concurrent log streaming).
    """

    _POLL_CACHE_TTL = 0.5

    _SERVICE_CHECK_TTL = 5.0
    _DEAD_SERVICE_STATES = ("FATAL", "EXITED", "BACKOFF")

    def __init__(self, container_id, service_status=None):
        self.pid = container_id
        self.returncode = None
        self._last_poll_ts = 0.0
        self._host_pid = None
        # Optional callable returning the supervisord state of scylla, so a
        # scylla crash (container stays up) is detected too.
        self._service_status = service_status
        self._last_service_ts = 0.0

    def poll(self):
        """Check if the container is still running; update returncode if it exited.

        Throttled: at most one liveness check per ``_POLL_CACHE_TTL`` seconds.
        After the container exits the cached returncode is returned immediately.
        """
        if self.returncode is not None:
            return self.returncode
        now = time.time()
        if now - self._last_poll_ts < self._POLL_CACHE_TTL:
            return self.returncode
        self._last_poll_ts = now

        # Resolve the host PID once.  This requires a single `podman inspect`
        # — typically completes in <50 ms and avoids repeated podman calls.
        # If the container is already gone the inspect fails and we mark it dead.
        if self._host_pid is None:
            try:
                self._host_pid = _get_container_host_pid(self.pid)
            except RuntimeError:
                self.returncode = -1
                return self.returncode

        # Instant liveness check — no subprocess, no podman lock contention.
        if not os.path.isdir(f"/proc/{self._host_pid}"):
            self.returncode = -1
        elif self._service_status and now - self._last_service_ts >= self._SERVICE_CHECK_TTL:
            self._last_service_ts = now
            state = (self._service_status() or "").upper()
            if state in self._DEAD_SERVICE_STATES:
                self.returncode = -1

        return self.returncode


# podman states of a container whose main process has exited; "removed" is ours
_STOPPED_STATES = ("exited", "stopped", "removed")

# Signals that still reach scylla as a container's PID 1: KILL/STOP are forced by
# the kernel, CONT always resumes, and scylla/seastar handles TERM/INT/HUP.
# Any other default-action signal is dropped for a PID-namespace init, including
# seastar's SIG_DFL re-raise of ABRT/SEGV: they print a backtrace but don't kill it.
_PID1_SIGNALS = {str(int(s)) for s in (signal.SIGKILL, signal.SIGSTOP, signal.SIGCONT,
                                        signal.SIGTERM, signal.SIGINT, signal.SIGHUP)} | {
    "KILL", "STOP", "CONT", "TERM", "INT", "HUP"}


def _get_container_host_pid(container_id):
    """Return the host-visible PID of a podman container's init process.

    This PID is used with ``nsenter`` to enter the container's network namespace
    from the host, allowing us to run ``ip`` and ``tc`` commands using the host's
    binaries rather than requiring them inside the container.
    """
    pid = _get_podman_client().get_container_pid(container_id)
    if pid is None:
        raise RuntimeError(f"Container {container_id} is not running or was not found")
    return pid


def _nsenter_net_run(container_id, command, check=False, host_pid=None):
    """Run a command inside a container's network namespace using nsenter.

    Uses ``nsenter --user --net`` to enter the container's user and network
    namespaces, then executes the given command using the *host's* binaries
    (e.g. ``ip``, ``tc``).  This avoids installing networking tools inside the
    container image.

    Args:
        container_id: podman container name or ID
        command: list of command arguments (e.g. ["ip", "route", "add", ...])
        check: if True, raise on non-zero exit
        host_pid: cached host PID (avoids an extra ``podman inspect`` call)

    Returns:
        subprocess.CompletedProcess
    """
    if host_pid is None:
        host_pid = _get_container_host_pid(container_id)
    full_cmd = ["nsenter", "-t", str(host_pid), "--user", "--net"] + list(command)
    try:
        res = run(full_cmd, stdout=PIPE, stderr=PIPE, text=True)
    except FileNotFoundError as exc:
        # nsenter (from util-linux) or the command itself (e.g. ip, tc
        # from iproute2) is not installed on the host.
        raise RuntimeError(
            f"Host binary not found while running {full_cmd!r}: {exc}. "
            f"Ensure 'nsenter' (util-linux) and 'ip'/'tc' (iproute2) "
            f"are installed on the host."
        ) from exc
    if check and res.returncode != 0:
        raise RuntimeError(
            f"nsenter command failed (container={container_id}): "
            f"cmd={command} stderr={res.stderr}"
        )
    return res


def _make_path_container_writable(path):
    """Make a host path writable for non-root users inside a bind-mounted container.

    Uses 0o775/0o664 (group-writable) rather than world-writable permissions.
    The container user (uid=999) typically shares the host user's group via
    podman's user namespace mapping, so group-write is sufficient.
    """
    if not os.path.exists(path):
        return

    def chmod_if_possible(target_path, mode):
        try:
            os.chmod(target_path, mode)
        except OSError as exc:
            LOGGER.warning("Failed to chmod %s to %s: %s", target_path, oct(mode), exc)

    if os.path.isdir(path):
        chmod_if_possible(path, 0o775)
        for root, dirs, files in os.walk(path):
            for dirname in dirs:
                chmod_if_possible(os.path.join(root, dirname), 0o775)
            for filename in files:
                chmod_if_possible(os.path.join(root, filename), 0o664)
    else:
        chmod_if_possible(path, 0o664)


def _get_image_runtime_user(image_name):
    cached = _IMAGE_RUNTIME_USER_CACHE.get(image_name)
    if cached is not None:
        return cached

    client = _get_podman_client()
    try:
        output = client.run_container(
            image=image_name,
            name=f"ccm-runtime-user-{uuid.uuid4().hex[:12]}",
            entrypoint="sh",
            command=["-lc", "id -u; id -g"],
            detach=False,
            remove=True,
        )
    except ContainerClientError as exc:
        LOGGER.warning(
            "Failed to determine runtime user for image %s: %s",
            image_name, exc,
        )
        return None

    lines = [line.strip() for line in output.splitlines() if line.strip()]
    if len(lines) < 2:
        LOGGER.warning(
            "Unexpected runtime user output for image %s: %s",
            image_name, output,
        )
        return None

    try:
        runtime_user = (int(lines[0]), int(lines[1]))
    except ValueError:
        LOGGER.warning(
            "Invalid runtime user output for image %s: %s",
            image_name, output,
        )
        return None

    _IMAGE_RUNTIME_USER_CACHE[image_name] = runtime_user
    return runtime_user


def _parse_cpuset(value):
    """Parse a cpuset string such as "0-2,5" into a set of CPU ids."""
    cpus = set()
    for part in value.split(","):
        lo, _, hi = part.partition("-")
        cpus.update(range(int(lo), int(hi or lo) + 1))
    return cpus


def _find_available_cpus(allowed, own_containers=()):
    """Return (`allowed` minus CPUs pinned by any running container, {own running container: its CPUs})."""
    busy = set()
    own_running = {}
    for name, cpuset in _get_podman_client().running_container_cpusets().items():
        cpus = _parse_cpuset(cpuset)
        busy |= cpus
        if name in own_containers:
            own_running[name] = sorted(cpus)
    return [cpu for cpu in allowed if cpu not in busy], own_running


def _list_podman_ipv4_networks():
    """Return all IPv4 podman network subnets visible to the local podman daemon."""
    networks = _get_podman_client().list_networks()

    subnets = []
    for network in networks:
        for subnet_info in network.get("subnets", []):
            subnet = subnet_info.get("subnet")
            if not subnet:
                continue
            try:
                parsed = ipaddress.ip_network(subnet, strict=False)
            except ValueError:
                continue
            if parsed.version == 4:
                subnets.append(parsed)
    return subnets


def _find_available_subnet_prefix(exclude_prefixes=None):
    """Pick a free 10.x.0.0/16 prefix for podman rack networks."""
    exclude_prefixes = set(exclude_prefixes or [])
    env_prefix = os.environ.get(SUBNET_PREFIX_ENV)
    if env_prefix:
        # Basic validation: must be "10.X" where X is 0-255
        parts = env_prefix.split(".")
        if len(parts) != 2 or parts[0] != "10":
            raise ValueError(
                f"{SUBNET_PREFIX_ENV}={env_prefix!r} is invalid; "
                f"expected format '10.X' where X is 0-255"
            )
        try:
            second = int(parts[1])
        except ValueError:
            raise ValueError(
                f"{SUBNET_PREFIX_ENV}={env_prefix!r} is invalid; "
                f"second octet must be an integer"
            )
        if not 0 <= second <= 255:
            raise ValueError(
                f"{SUBNET_PREFIX_ENV}={env_prefix!r} is invalid; "
                f"second octet must be 0-255, got {second}"
            )
        # Check for conflicts with existing podman networks even when an
        # explicit prefix is given — the user may not be aware of collisions.
        used_subnets = _list_podman_ipv4_networks()
        candidate = ipaddress.ip_network(f"{env_prefix}.0.0/16")
        for used in used_subnets:
            if candidate.overlaps(used):
                LOGGER.warning(
                    "%s=%s overlaps existing podman network %s — using anyway",
                    SUBNET_PREFIX_ENV,
                    env_prefix,
                    used,
                )
                break
        return env_prefix

    used_subnets = _list_podman_ipv4_networks()
    # Start at 10.89 to avoid common ranges: 10.0/8 (cloud VPCs),
    # 10.88.0.0/16 (podman default CNI bridge).
    for second_octet in range(89, 256):
        prefix = f"10.{second_octet}"
        if prefix in exclude_prefixes:
            continue
        candidate = ipaddress.ip_network(f"{prefix}.0.0/16")
        if any(candidate.overlaps(used_subnet) for used_subnet in used_subnets):
            continue
        return prefix

    raise RuntimeError("Could not find a free 10.x.0.0/16 subnet prefix for podman")


def _is_subnet_conflict(stderr_text):
    if not stderr_text:
        return False
    lowered = stderr_text.lower()
    return "subnet" in lowered and ("already used" in lowered or "overlaps" in lowered)


class PodmanNetworkTopology:
    """Manages podman networks for a topology-aware ScyllaDB cluster.

    Creates one podman network per rack. Nodes in the same rack share a network.
    The host routes between rack subnets. Latency is simulated by applying
    ``tc``/``netem`` rules via ``nsenter`` from the host into each container's
    network namespace — the host's ``tc`` binary is used, so no networking
    tools need to be installed inside the container image.
    """

    def __init__(
        self,
        cluster_name,
        topology,
        inter_rack_delay_ms=1,
        inter_dc_delay_ms=50,
        packet_loss_percent=0.0,
        subnet_prefix=DEFAULT_RACK_SUBNET_PREFIX,
        reserve_monitoring_ip=True,
    ):
        """
        Args:
            cluster_name: CCM cluster name (used in network naming)
            topology: OrderedDict[dc_name -> OrderedDict[rack_name -> node_count]]
            inter_rack_delay_ms: Latency in ms between racks in the same DC
            inter_dc_delay_ms: Latency in ms between different DCs
            packet_loss_percent: Packet loss percentage for cross-DC traffic
            subnet_prefix: The 10.x prefix used for rack subnets (for example 10.89)
            reserve_monitoring_ip: keep gateway-1 free for Prometheus (off on load,
                so racks saved before the reservation still load)
        """
        self.cluster_name = cluster_name
        self.topology = topology
        if inter_rack_delay_ms < 0:
            raise ValueError(
                f"inter_rack_delay_ms must be >= 0, got {inter_rack_delay_ms}"
            )
        if inter_dc_delay_ms < 0:
            raise ValueError(f"inter_dc_delay_ms must be >= 0, got {inter_dc_delay_ms}")
        if not (0.0 <= packet_loss_percent <= 100.0):
            raise ValueError(
                f"packet_loss_percent must be between 0 and 100, got {packet_loss_percent}"
            )
        self.inter_rack_delay_ms = inter_rack_delay_ms
        self.inter_dc_delay_ms = inter_dc_delay_ms
        self.packet_loss_percent = packet_loss_percent
        self.subnet_prefix = subnet_prefix
        self.reserve_monitoring_ip = reserve_monitoring_ip

        # Mapping: (dc, rack) -> {network_name, subnet, gateway, rack_idx}
        self.rack_networks = OrderedDict()
        # Mapping: node_name -> {dc, rack, ip, network_name, subnet}
        self.node_assignments = OrderedDict()
        # Mapping: dc_name -> set of rack subnets in that DC
        self.dc_subnets = {}
        # Mapping: sanitized network_name -> original (dc, rack), to detect
        # distinct topology names sanitizing to the same network name.
        self._network_name_sources = {}

        self._build_assignments()

    def _build_assignments(self):
        """Build the IP/network assignments from the topology."""
        rack_idx = 0
        node_idx_global = 0

        for dc, racks in self.topology.items():
            dc_rack_subnets = []
            for rack, node_count in racks.items():
                rack_idx += 1
                if rack_idx > 255:
                    raise ValueError(
                        f"Too many racks ({rack_idx}): max 255 racks supported "
                        f"(subnet {self.subnet_prefix}.{rack_idx}.0/24 would be invalid)"
                    )
                subnet = f"{self.subnet_prefix}.{rack_idx}.0/24"
                gateway = f"{self.subnet_prefix}.{rack_idx}.{RACK_GATEWAY_HOST}"
                network_name = self._network_name(dc, rack)

                # Gateway-1 is reserved for the monitoring Prometheus, which can be enabled later.
                max_nodes = RACK_GATEWAY_HOST - (2 if self.reserve_monitoring_ip else 1)
                if node_count > max_nodes:
                    reserved = f", monitoring at .{RACK_GATEWAY_HOST - 1}" if self.reserve_monitoring_ip else ""
                    raise ValueError(
                        f"Too many nodes ({node_count}) in {dc}/{rack}: "
                        f"max {max_nodes} nodes per rack "
                        f"(gateway is at .{RACK_GATEWAY_HOST}{reserved})"
                    )

                self.rack_networks[(dc, rack)] = {
                    "network_name": network_name,
                    "subnet": subnet,
                    "gateway": gateway,
                    "rack_idx": rack_idx,
                }
                dc_rack_subnets.append(subnet)

                for node_offset in range(1, node_count + 1):
                    node_idx_global += 1
                    node_name = f"node{node_idx_global}"
                    ip = f"{self.subnet_prefix}.{rack_idx}.{node_offset}"
                    self.node_assignments[node_name] = {
                        "dc": dc,
                        "rack": rack,
                        "ip": ip,
                        "network_name": network_name,
                        "subnet": subnet,
                        "rack_idx": rack_idx,
                    }
            self.dc_subnets[dc] = dc_rack_subnets

    def _network_name(self, dc, rack):
        """Generate a podman network name for a rack.

        Raises ValueError if two distinct (dc, rack) pairs sanitize to the
        same network name (e.g. "a_b" and "a-b" both becoming "a-b").
        """

        safe_cluster = _sanitize_podman_name(self.cluster_name)
        safe_dc = _sanitize_podman_name(dc)
        safe_rack = _sanitize_podman_name(rack)
        name = f"ccm-{safe_cluster}-{safe_dc}-{safe_rack}"

        source = (dc, rack)
        existing_source = self._network_name_sources.get(name)
        if existing_source is not None and existing_source != source:
            raise ValueError(
                f"DC/rack names {existing_source} and {source} both sanitize to "
                f"the same podman network name {name!r}; rename one to avoid "
                "a subnet conflict"
            )
        self._network_name_sources[name] = source
        return name

    def create_networks(self):
        """Create all podman networks for the topology."""
        client = _get_podman_client()
        self.created_networks = []
        for (dc, rack), info in self.rack_networks.items():
            name = info["network_name"]
            subnet = info["subnet"]
            gateway = info["gateway"]
            network_info = _inspect_network(name)
            if network_info is not None:
                owner_pid = _resource_owner_pid(_network_owner_labels(network_info))
                attached_names = _network_attached_container_names(network_info)
                subnets = network_info.get("subnets", [])
                network_subnet = None
                network_gateway = None
                if isinstance(subnets, list) and subnets:
                    first_subnet = subnets[0]
                    if isinstance(first_subnet, dict):
                        network_subnet = first_subnet.get("subnet")
                        network_gateway = first_subnet.get("gateway")
                if owner_pid is None:
                    raise RuntimeError(
                        f"Refusing to remove existing network {name}: "
                        f"missing {PODMAN_RESOURCE_OWNER_LABEL} label"
                    )
                owned_by_current = owner_pid == os.getpid()
                # Attached-container state, not creator-PID liveness, decides
                # safety: a "ccm create -s" process exits right after start
                # while the network is still legitimately in use.
                if attached_names and not owned_by_current:
                    raise RuntimeError(
                        f"Refusing to remove existing network {name}: "
                        f"containers still attached: {sorted(attached_names)}"
                    )
                # A live foreign owner may be between network and first container creation.
                if not owned_by_current and _pid_is_alive(owner_pid):
                    raise RuntimeError(
                        f"Refusing to remove existing network {name}: "
                        f"owned by live process {owner_pid}"
                    )
                if owned_by_current:
                    if network_subnet == subnet and network_gateway == gateway:
                        LOGGER.debug("Reusing existing podman network %s (%s)", name, subnet)
                        continue
                    if attached_names:
                        raise RuntimeError(
                            f"Refusing to recreate in-use network {name}: "
                            f"containers still attached: {sorted(attached_names)}"
                        )
                try:
                    client.remove_network(name, force=True, check=True)
                except ContainerClientError as exc:
                    raise RuntimeError(
                        f"Failed to remove existing podman network {name}: {exc}"
                    )
            try:
                client.create_network(
                    name,
                    subnet=subnet,
                    gateway=gateway,
                    labels=_resource_labels(),
                    # Podman 6 / Netavark 2 default to isolate=strict, which drops cross-rack traffic.
                    options={"isolate": "false"},
                )
            except ContainerClientError as exc:
                raise RuntimeError(f"Failed to create podman network {name}: {exc}")
            self.created_networks.append(name)
            LOGGER.debug("Created podman network %s (%s)", name, subnet)

    def destroy_created_networks(self):
        """Roll back only networks the last create_networks() created; reused ones may be in use."""
        client = _get_podman_client()
        remaining = []
        for name in getattr(self, "created_networks", []):
            try:
                client.remove_network(name, force=True, check=True)
            except ContainerClientError as exc:
                LOGGER.warning("Failed to roll back podman network %s: %s", name, exc)
                remaining.append(name)
        self.created_networks = remaining

    def destroy_networks(self):
        """Remove all podman networks for this topology."""
        client = _get_podman_client()
        for (dc, rack), info in self.rack_networks.items():
            name = info["network_name"]
            network_info = _inspect_network(name)
            if network_info is None:
                continue
            owner_pid = _resource_owner_pid(_network_owner_labels(network_info))
            if owner_pid is None:
                # Mirrors create_networks(): a network with this deterministic
                # name exists but wasn't created by us (no ownership label).
                # Never force-remove a resource we don't own.
                LOGGER.warning(
                    "Skipping removal of network %s: missing %s label "
                    "(not created by this process)",
                    name,
                    PODMAN_RESOURCE_OWNER_LABEL,
                )
                continue
            attached_names = _network_attached_container_names(network_info)
            owned_by_current = owner_pid == os.getpid()
            # Attachment state, not creator-PID liveness, decides safety here too.
            if attached_names and not owned_by_current:
                LOGGER.warning(
                    "Skipping removal of network %s: containers still attached: %s",
                    name,
                    sorted(attached_names),
                )
                continue
            if not owned_by_current and _pid_is_alive(owner_pid):
                LOGGER.warning(
                    "Skipping removal of network %s: owned by live process %s",
                    name,
                    owner_pid,
                )
                continue
            client.remove_network(name, force=True)

    def get_node_ip(self, node_name):
        """Get the assigned rack IP for a node."""
        return self.node_assignments[node_name]["ip"]

    def get_node_network(self, node_name):
        """Get the podman network name for a node's rack."""
        return self.node_assignments[node_name]["network_name"]

    def get_foreign_subnets(self, node_name):
        """Get subnets that are not the node's own rack subnet, grouped by relationship.

        Returns:
            dict with keys 'inter_rack' and 'inter_dc', each a list of subnet strings.
        """
        node_info = self.node_assignments[node_name]
        own_dc = node_info["dc"]
        own_subnet = node_info["subnet"]

        inter_rack = []
        inter_dc = []

        for (dc, rack), info in self.rack_networks.items():
            if info["subnet"] == own_subnet:
                continue
            if dc == own_dc:
                inter_rack.append(info["subnet"])
            else:
                inter_dc.append(info["subnet"])

        return {"inter_rack": inter_rack, "inter_dc": inter_dc}

    def get_routes_for_node(self, node_name):
        """Get the ip route commands needed inside a container for cross-rack connectivity.

        Returns a list of (destination_subnet, gateway_ip) tuples.
        """
        node_info = self.node_assignments[node_name]
        own_subnet = node_info["subnet"]
        own_gateway = self.rack_networks[(node_info["dc"], node_info["rack"])][
            "gateway"
        ]

        routes = []
        for (dc, rack), info in self.rack_networks.items():
            if info["subnet"] != own_subnet:
                routes.append((info["subnet"], own_gateway))
        return routes

    def build_tc_commands(self, node_name):
        """Build tc/netem commands to apply inside a container.

        Creates a classful qdisc with prio bands:
        - Band 1: default (no delay) — intra-rack traffic
        - Band 2: inter-rack same DC (configurable delay)
        - Band 3: inter-DC (configurable delay + optional packet loss)
        """
        foreign = self.get_foreign_subnets(node_name)
        commands = []

        iface = _net_interface()
        # Root qdisc: prio with 4 bands, all traffic defaults to band 1 (no delay)
        commands.append(
            f"tc qdisc add dev {iface} root handle 1: prio bands 4 "
            "priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0"
        )

        # Band 2: inter-rack same DC
        if foreign["inter_rack"] and self.inter_rack_delay_ms > 0:
            commands.append(
                f"tc qdisc add dev {iface} parent 1:2 handle 20: "
                f"netem delay {self.inter_rack_delay_ms}ms"
            )
            for subnet in foreign["inter_rack"]:
                commands.append(
                    f"tc filter add dev {iface} parent 1:0 protocol ip u32 "
                    f"match ip dst {subnet} flowid 1:2"
                )

        # Band 3: inter-DC
        if foreign["inter_dc"] and (self.inter_dc_delay_ms > 0 or self.packet_loss_percent > 0):
            netem_parts = []
            if self.inter_dc_delay_ms > 0:
                netem_parts.append(f"delay {self.inter_dc_delay_ms}ms")
            if self.packet_loss_percent > 0:
                netem_parts.append(f"loss {self.packet_loss_percent}%")
            commands.append(
                f"tc qdisc add dev {iface} parent 1:3 handle 30: "
                f"netem {' '.join(netem_parts)}"
            )
            for subnet in foreign["inter_dc"]:
                commands.append(
                    f"tc filter add dev {iface} parent 1:0 protocol ip u32 "
                    f"match ip dst {subnet} flowid 1:3"
                )

        # only the root qdisc: no delay/loss configured, nothing to shape
        if len(commands) == 1:
            return []
        return commands

    def to_dict(self):
        """Serialize network state for persistence.

        Only the topology and delay parameters are persisted. node_assignments
        and rack_networks are deterministically recomputed from the topology
        by _build_assignments() on load.

        Note: ``topology`` is an ``OrderedDict`` but we convert to plain
        ``dict`` here.  This is intentional — ``ruamel.yaml`` preserves
        insertion order for mappings, so the round-trip is order-stable.
        """
        return {
            "topology": {dc: dict(racks) for dc, racks in self.topology.items()},
            "inter_rack_delay_ms": self.inter_rack_delay_ms,
            "inter_dc_delay_ms": self.inter_dc_delay_ms,
            "packet_loss_percent": self.packet_loss_percent,
            "subnet_prefix": self.subnet_prefix,
        }

    @classmethod
    def from_dict(cls, cluster_name, data):
        """Deserialize network state."""
        topology = OrderedDict()
        for dc, racks in data["topology"].items():
            topology[dc] = OrderedDict(racks)
        return cls(
            cluster_name=cluster_name,
            topology=topology,
            inter_rack_delay_ms=data.get("inter_rack_delay_ms", 1),
            inter_dc_delay_ms=data.get("inter_dc_delay_ms", 50),
            packet_loss_percent=data.get("packet_loss_percent", 0.0),
            subnet_prefix=data.get("subnet_prefix", DEFAULT_RACK_SUBNET_PREFIX),
            reserve_monitoring_ip=False,
        )


class ScyllaPodmanCluster(ScyllaCluster):
    """A ScyllaDB cluster running in podman containers with network topology support.

    Each node runs in a podman container on a per-rack podman network.
    The host routes between rack networks.  Latency simulation uses the
    host's ``tc``/``netem`` binaries applied via ``nsenter`` into each
    container's network namespace — no networking tools need to be
    installed inside the container image.
    A dedicated CQL client container sits on Rack1's network.
    """

    def __init__(self, *args, **kwargs):
        podman_img = kwargs.pop("podman_image", None)
        docker_img = kwargs.pop("docker_image", None)
        self.podman_image = podman_img or docker_img
        # Podman short-name enforcement needs a registry (same rule as ScyllaDockerCluster).
        _registry = (self.podman_image or '').split('/')[0]
        if '/' in (self.podman_image or '') and not ({'.', ':'} & set(_registry) or _registry == 'localhost'):
            self.podman_image = f'docker.io/{self.podman_image}'
        if not self.podman_image:
            raise common.ArgumentError(
                "podman_image is required for ScyllaPodmanCluster"
            )
        self.inter_rack_delay_ms = kwargs.pop("inter_rack_delay_ms", 1)
        self.inter_dc_delay_ms = kwargs.pop("inter_dc_delay_ms", 50)
        self.packet_loss_percent = kwargs.pop("packet_loss_percent", 0.0)
        self.pinning = kwargs.pop("pinning", False)
        self.network_topology = None
        self._cpu_assignments = {}
        self._cpu_assignments_lock = threading.Lock()
        # Lock protecting the one-time image config extraction (see _get_image_conf_cache_dir).
        self._image_conf_cache_lock = threading.Lock()
        # Shared manager for log streaming.
        self._log_manager = None
        # Pass docker_image to parent so it skips install_dir validation
        kwargs["docker_image"] = self.podman_image
        super(ScyllaPodmanCluster, self).__init__(*args, **kwargs)

    def _get_image_conf_cache_dir(self):
        """Return a directory containing /etc/scylla extracted from the image.

        The extraction runs exactly once per cluster (on first call).  Every
        subsequent call — including calls from different nodes during populate()
        — just returns the cached directory.  A threading lock prevents a
        double-extraction if populate() is ever parallelised.
        """
        cache_dir = os.path.join(self.get_path(), "_image_conf_cache")
        # Fast path: cache already populated (check without the lock).
        if os.path.exists(os.path.join(cache_dir, "scylla.yaml")):
            return cache_dir
        with self._image_conf_cache_lock:
            # Re-check inside the lock to handle concurrent callers.
            if os.path.exists(os.path.join(cache_dir, "scylla.yaml")):
                return cache_dir
            LOGGER.info(
                "Extracting image config from %s into cluster cache (one-time per cluster)",
                self.podman_image,
            )
            _extract_image_conf(self.podman_image, cache_dir)
        return cache_dir

    def get_install_dir(self):
        return None

    def _ensure_managers(self):
        # Shared log streaming; also used on the
        # ClusterFactory load path where populate() is never called.
        if self._log_manager is None:
            self._log_manager = ContainerLogManager(self.get_container_client())

    def _ensure_image_pulled(self):
        """Pull the image if it is not present locally."""
        client = _get_podman_client()
        if not client.image_exists(self.podman_image):
            LOGGER.info("Pulling image %s (not present locally)...", self.podman_image)
            if not client.pull_image(self.podman_image):
                raise RuntimeError(f"Failed to pull podman image {self.podman_image}")

    def get_container_client(self):
        """Return the shared PodmanClient used for all container operations."""
        return _get_podman_client()

    def populate(
        self,
        nodes,
        debug=False,
        tokens=None,
        use_vnodes=False,
        ipprefix=None,
        ipformat=None,
    ):
        """Populate the cluster, creating podman networks and assigning IPs based on topology."""
        if ipprefix is not None:
            LOGGER.warning(
                "ipprefix is ignored for podman clusters (IPs come from network topology)"
            )
        if ipformat is not None:
            LOGGER.warning(
                "ipformat is ignored for podman clusters (IPs come from network topology)"
            )

        self._ensure_image_pulled()

        # Parse the topology exactly like the base class does
        topology = self._parse_topology(nodes)

        # Build node_locations from topology
        node_count = 0
        node_locations = []
        dcs = list(topology.keys())
        for dc, racks in topology.items():
            for rack, n in racks.items():
                node_count += n
                for _ in range(n):
                    node_locations.append((dc, rack))

        if node_count < 1:
            raise common.ArgumentError(f"invalid topology {topology}")

        for i in range(1, node_count + 1):
            if f"node{i}" in self.nodes:
                raise common.ArgumentError(f"Cannot create existing node node{i}")

        # Create the network topology manager
        tried_prefixes = set()
        self.network_topology = None
        max_subnet_retries = 167  # 10.89 through 10.255
        for _attempt in range(max_subnet_retries):
            subnet_prefix = _find_available_subnet_prefix(
                exclude_prefixes=tried_prefixes
            )
            tried_prefixes.add(subnet_prefix)
            self.network_topology = PodmanNetworkTopology(
                cluster_name=self.network_cluster_name(),
                topology=topology,
                inter_rack_delay_ms=self.inter_rack_delay_ms,
                inter_dc_delay_ms=self.inter_dc_delay_ms,
                packet_loss_percent=self.packet_loss_percent,
                subnet_prefix=subnet_prefix,
            )
            try:
                self.network_topology.create_networks()
                break
            except RuntimeError as exc:
                self.network_topology.destroy_created_networks()
                if not _is_subnet_conflict(str(exc)) or os.environ.get(
                    SUBNET_PREFIX_ENV
                ):
                    raise
                LOGGER.warning(
                    "Podman subnet prefix %s is already in use; retrying with another prefix",
                    subnet_prefix,
                )
        else:
            raise RuntimeError(
                f"Could not find a free subnet prefix after {max_subnet_retries} attempts"
            )

        # Override ipformat so that get_node_ip returns our assigned IPs
        # We can't use the standard ip format since IPs come from the topology
        self.use_vnodes = use_vnodes

        try:
            # Initialize the shared log manager for this cluster.
            self._ensure_managers()

            if dcs != [None]:
                self.set_configuration_options(values={"endpoint_snitch": self.snitch})

            if tokens is None and not use_vnodes:
                if len(dcs) <= 1:
                    tokens = self.balanced_tokens(node_count)
                else:
                    tokens = self.balanced_tokens_across_dcs(node_locations)

            for i in range(1, node_count + 1):
                tk = None
                if tokens is not None and i - 1 < len(tokens):
                    tk = tokens[i - 1]
                dc, rack = node_locations[i - 1]
                self.new_node(
                    i, debug=debug, initial_token=tk, data_center=dc, rack=rack
                )
                self._update_config()
        except Exception:
            # Clean up any partially-created node directories, then destroy
            # networks to avoid leaked resources.
            LOGGER.warning(
                "populate() failed; cleaning up %d node(s) and podman networks for cluster %s",
                len(self.nodes), self.name,
            )
            for node in list(self.nodes.values()):
                try:
                    LOGGER.debug("Removing node directory: %s", node.get_path())
                    common.rmdirs(node.get_path())
                except Exception:
                    pass
            self.nodes.clear()
            self.network_topology.destroy_created_networks()
            raise

        # Prepare directory permissions for all nodes before starting
        # containers.  This runs the expensive ``podman unshare chmod -R``
        # exactly once during cluster setup instead of O(N) times during
        # node start.
        self._prepare_cluster_permissions()

        self.cluster_cleanup()
        if self.pinning:
            self._refresh_cpu_assignments()

        return self

    # Scaled with cluster size (container creation is serialised, ~20 s per
    # node, plus a 120 s base); derived on read so a reloaded cluster gets it too.
    @property
    def default_wait_for_binary_proto(self):
        base = getattr(self, "_default_wait_for_binary_proto", 420)
        return max(base, 120 + 20 * len(getattr(self, "nodes", {})))

    @default_wait_for_binary_proto.setter
    def default_wait_for_binary_proto(self, value):
        self._default_wait_for_binary_proto = value

    def _prepare_cluster_permissions(self):
        """Perform the expensive ``podman unshare chmod -R a+rwX`` once for all nodes.

        Called during ``populate()`` after node directories are created and
        their ownership has been handed to the container user.  This avoids
        repeating the recursive chmod per-node during ``create_container()``,
        which is a significant bottleneck when starting 50-100 containers
        concurrently.
        """
        runtime_user = _get_image_runtime_user(self.podman_image)
        if runtime_user is None:
            LOGGER.warning(
                "Unable to determine runtime user for image %s; "
                "skipping cluster-level permission setup",
                self.podman_image,
            )
            return
        uid, gid = runtime_user
        client = _get_podman_client()
        paths = [
            host_path
            for node in self.nodelist()
            for directory in node.share_directories
            if os.path.exists(host_path := os.path.join(node.get_path(), directory))
        ]
        if not paths:
            return
        # batch all paths into two unshare calls
        returncode, stdout, stderr = client.unshare(["chown", "-R", f"{uid}:{gid}", *paths])
        if returncode != 0:
            LOGGER.warning(
                "Failed to chown node directories to %s:%s via podman unshare: %s",
                uid, gid, stderr,
            )
        returncode, stdout, stderr = client.unshare(["chmod", "-R", "a+rwX", *paths])
        if returncode != 0:
            LOGGER.warning(
                "Failed to chmod node directories to a+rwX via podman unshare: %s",
                stderr,
            )

    def _compute_cpu_assignments(self):
        """Compute non-overlapping CPU assignments for each node.

        When pinning is enabled and there are enough host CPUs, each
        node is assigned a contiguous block of CPUs sized to that
        node's ``smp()`` value. If there are not enough host CPUs,
        pinning is disabled with a warning.

        The assignments are stored in ``self._cpu_assignments`` as
        ``{node_name: [cpu_id, ...]}``. The map is intentionally NOT
        persisted in cluster.conf -- it is recomputed on populate and
        before node starts so that a cluster loaded on a different
        machine (or after a CPU hotplug) gets a valid assignment.
        """
        nodes = list(self.nodes.values())
        if not nodes:
            self._cpu_assignments = {}
            return

        try:
            available = host_cpu_count()
        except NotImplementedError:
            LOGGER.warning("Cannot determine host CPU count; disabling CPU pinning")
            self.pinning = False
            self._cpu_assignments = {}
            return

        # Honor the process affinity/cgroup cpuset: ids need not start at 0.
        allowed = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else list(range(available))
        by_container = {getattr(node, "podman_name", None): node for node in nodes}
        allowed, own_running = _find_available_cpus(allowed, own_containers=by_container)
        available = min(available, len(allowed))
        # Running nodes keep their actual CPUs, so restarted nodes cannot overlap them.
        assignments = {by_container[name].name: cpus for name, cpus in own_running.items()}
        node_cpu_counts = [
            (node, int(node.smp())) for node in nodes if node.name not in assignments
        ]
        total_cores_needed = sum(node_smp for _, node_smp in node_cpu_counts)

        if total_cores_needed > available:
            LOGGER.warning(
                "CPU pinning requires %d cores across %d node(s) but host "
                "has only %d; starting unpinned this time",
                total_cores_needed,
                len(node_cpu_counts),
                available,
            )
            # transient (other clusters hold the cores): don't persist pinning=False
            self._cpu_assignments = {}
            return

        LOGGER.info(
            "CPU pinning enabled: %d node(s) require %d cores (host has %d)",
            len(node_cpu_counts),
            total_cores_needed,
            available,
        )
        cpu_offset = 0
        for node, node_smp in node_cpu_counts:
            core_list = allowed[cpu_offset:cpu_offset + node_smp]
            assignments[node.name] = core_list
            cpu_offset += node_smp
        self._cpu_assignments = assignments

    def _refresh_cpu_assignments(self):
        """Recompute CPU pinning from current node state when enabled.

        Guarded by a lock: node starts triggered concurrently (outside of
        start_nodes(), which freezes one shared map before kicking off
        parallel starts) must not race computing overlapping CPU sets.
        """
        if not self.pinning:
            self._cpu_assignments = {}
            return

        with self._cpu_assignments_lock:
            previous_pinning = self.pinning
            self._compute_cpu_assignments()
            if self.pinning != previous_pinning:
                self._update_config()

    def _parse_topology(self, nodes):
        """Parse the nodes argument into an OrderedDict topology, same as base class."""
        topology = OrderedDict()
        if isinstance(nodes, int):
            topology["dc1"] = OrderedDict([("RAC1", nodes)])
        elif isinstance(nodes, list):
            for i, n in enumerate(nodes):
                dc = f"dc{i + 1}"
                topology[dc] = OrderedDict([("RAC1", n)])
        elif isinstance(nodes, dict):
            for dc, x in nodes.items():
                if isinstance(x, int):
                    topology[dc] = OrderedDict([("RAC1", x)])
                elif isinstance(x, list):
                    topology[dc] = OrderedDict(
                        [(f"RAC{i}", n) for i, n in enumerate(x, start=1)]
                    )
                elif isinstance(x, dict):
                    topology[dc] = OrderedDict([(rack, n) for rack, n in x.items()])
                else:
                    raise common.ArgumentError(
                        f"invalid dc racks type {type(x)}: {x}: nodes={nodes}"
                    )
        else:
            raise common.ArgumentError(f"invalid nodes type {type(nodes)}: {nodes}")
        if any(n < 0 for racks in topology.values() for n in racks.values()):
            raise common.ArgumentError(f"negative node count in topology: nodes={nodes}")
        return topology

    def get_node_ip(self, nodeid):
        """Return the rack IP for a node from the topology."""
        if self.network_topology:
            node_name = f"node{nodeid}"
            if node_name in self.network_topology.node_assignments:
                return self.network_topology.node_assignments[node_name]["ip"]
        # Fallback during early initialization
        return super().get_node_ip(nodeid)

    def add(self, node, is_seed, data_center=None, rack=None):
        # Refuse before Cluster.add() registers the node, so nothing is half-added.
        if self.network_topology and node.name not in self.network_topology.node_assignments:
            raise NotImplementedError(
                f"Cannot add node {node.name}: podman clusters have a fixed "
                "topology set at populate(); growing a rack is not supported"
            )
        return super().add(node, is_seed, data_center, rack)

    def create_node(
        self,
        name,
        auto_bootstrap,
        storage_interface,
        jmx_port,
        remote_debug_port,
        initial_token,
        save=True,
        binary_interface=None,
        thrift_interface=None,
    ):
        if thrift_interface is not None:
            warnings.warn(
                "thrift_interface is deprecated and will be removed in a future version",
                DeprecationWarning,
                stacklevel=2,
            )

        return ScyllaPodmanNode(
            name,
            self,
            auto_bootstrap,
            storage_interface,
            jmx_port,
            remote_debug_port,
            initial_token,
            save=save,
            binary_interface=binary_interface,
            scylla_manager=self._scylla_manager,
        )

    def start_nodes(
        self,
        nodes=None,
        no_wait=False,
        verbose=False,
        wait_for_binary_proto=None,
        wait_other_notice=None,
        wait_normal_token_owner=None,
        jvm_args=None,
        profile_options=None,
        quiet_start=False,
    ):
        """Start nodes, then apply any configured tc/netem rules.

        CQL readiness is verified by probing the CQL port via ``podman exec``
        instead of the parent's log-based waits.
        """

        if wait_for_binary_proto is None:
            wait_for_binary_proto = self.force_wait_for_cluster_start
        if wait_other_notice is None:
            wait_other_notice = self.force_wait_for_cluster_start
        if wait_normal_token_owner is None and wait_other_notice:
            wait_normal_token_owner = True
        self.debug(
            f"start_nodes: no_wait={no_wait} "
            f"wait_for_binary_proto={wait_for_binary_proto} "
            f"wait_other_notice={wait_other_notice} "
            f"wait_normal_token_owner={wait_normal_token_owner} "
            f"force_wait_for_cluster_start={self.force_wait_for_cluster_start}"
        )
        self.started = True

        if self.pinning:
            self._refresh_cpu_assignments()

        if jvm_args is None:
            jvm_args = []

        marks = []
        if wait_other_notice:
            marks = [
                (node, node.mark_log())
                for node in list(self.nodes.values())
                if node.is_running()
            ]

        if nodes is None:
            nodes = list(self.nodes.values())
        elif isinstance(nodes, ScyllaNode):
            nodes = [nodes]

        started = []
        for node in nodes:
            if not node.is_running():
                # mark before start so watch_log_for_alive sees startup messages;
                # base mark_log avoids streaming from the stale container id
                mark = ScyllaNode.mark_log(node)
                # Skip the parent's watch_log_for — CQL readiness is verified
                # via podman exec inside node.start().
                p = node.start(
                    update_pid=False,
                    jvm_args=jvm_args,
                    profile_options=profile_options,
                    no_wait=no_wait,
                    wait_for_binary_proto=wait_for_binary_proto,
                    wait_other_notice=wait_other_notice,
                    wait_normal_token_owner=False,
                )
                started.append((node, p, mark))
                marks.append((node, mark))

        # Skip __update_pids (parent stores _process_scylla reference) and
        # the is_running() check — podman nodes set their own pid and
        # _process_scylla during _start_scylla().

        if wait_other_notice:
            for old_node, mark in marks:
                for node, _, _ in started:
                    if old_node is not node:
                        old_node.watch_log_for_alive(
                            node, from_mark=mark,
                            timeout=self.default_wait_other_notice_timeout,
                        )
                        old_node.watch_rest_for_alive(
                            node,
                            timeout=self.default_wait_other_notice_timeout,
                            wait_normal_token_owner=wait_normal_token_owner,
                        )

        # Apply tc/netem rules now that all nodes are running
        self.apply_network_shaping()
        return started

    def apply_network_shaping(self, nodes=None):
        """Apply tc/netem delay/loss rules to running nodes; no-op if none configured.

        ``start_nodes()`` calls this automatically; callers starting nodes
        via ``node.start()`` directly must call it themselves.

        Args:
            nodes: nodes to shape; defaults to every node in the cluster.
        """
        if not self.network_topology:
            return
        target_nodes = list(nodes) if nodes is not None else self.nodelist()
        # a single rack never gets rules, so there is nothing to apply or remove
        if len(self.network_topology.rack_networks) <= 1 or not target_nodes:
            return

        def shape(node):
            if node.is_running() and node.pid:
                node._apply_tc_rules()
                return None, None
            return node.name, None

        def shape_safe(node):
            try:
                return shape(node)
            except Exception as exc:  # noqa: BLE001 - report, don't swallow
                return None, (node.name, exc)

        with concurrent.futures.ThreadPoolExecutor(
            max_workers=min(16, len(target_nodes))
        ) as pool:
            results = list(pool.map(shape_safe, target_nodes))
        skipped = [name for name, _ in results if name]
        failures = [failure for _, failure in results if failure]
        if skipped:
            LOGGER.warning(
                "Skipped tc/netem rules for %d node(s) that are not running: %s",
                len(skipped), ", ".join(skipped),
            )
        if failures:
            details = ", ".join(f"{name}: {exc}" for name, exc in failures)
            raise RuntimeError(
                f"Failed to apply tc/netem network shaping on {len(failures)} "
                f"node(s): {details}"
            )

    def _batch_remove_nodes(self, nodes):
        """Remove several nodes' containers in a few batched `rm` calls
        instead of one `podman rm` subprocess per node.

        Falls back to per-node removal (trying each node's alternate
        target) only for whichever containers a batch failed to remove.

        Returns the names of nodes whose container could not be removed.
        """
        nodes = list(nodes)
        failed_nodes = set()
        if not nodes:
            return failed_nodes
        primary_target_to_node = {}
        for n in nodes:
            targets = n._detach_container()
            if targets and not n._is_safe_remove_target(targets[0]):
                targets = []  # no container id and the name belongs to someone else
            n._pending_remove_targets = targets
            if targets:
                primary_target_to_node[targets[0]] = n

        if not primary_target_to_node:
            return failed_nodes
        client = self.get_container_client()
        failed_targets = client.remove_containers(
            list(primary_target_to_node.keys()), force=True, volumes=True, chunk_size=10
        )
        for target in failed_targets:
            n = primary_target_to_node[target]
            removed = False
            for fallback in n._pending_remove_targets:
                if not n._is_safe_remove_target(fallback):
                    continue
                try:
                    client.remove_container(fallback, force=True, volumes=True, check=True)
                    removed = True
                    break
                except ContainerClientError as exc:
                    # The batch may have removed it before failing on another chunk member;
                    # a failed inspect is not proof of removal, only "no such container" is.
                    if "no such container" in str(exc).lower():
                        removed = True
                        break
                    LOGGER.warning("podman rm -f %s failed: %s", fallback, exc)
            if not removed:
                failed_nodes.add(n.name)
                LOGGER.error(
                    "Failed to remove container for %s using targets %s",
                    n.name,
                    n._pending_remove_targets,
                )
        return failed_nodes

    def clear(self):
        """Remove all containers, then wipe node data directories.

        Overrides Cluster.clear() because the base implementation only stops
        the Scylla process inside containers via supervisorctl, leaving the
        containers themselves running. This override force-removes containers
        before wiping data, while preserving the current topology so the
        cluster can be started again in the same process.
        """
        # Like base clear() -> stop(): don't leave the stack scraping removed nodes.
        try:
            self._stop_monitoring()
        except Exception:
            LOGGER.warning("Failed to stop monitoring during clear()", exc_info=True)
        # Force-stop and remove all node containers (podman rm -f handles running containers).
        # Keep the topology in memory so `cluster.start()` can recreate the
        # containers and reuse the same rack networks in this process.
        try:
            failed_nodes = self._batch_remove_nodes(self.nodes.values())
        except Exception:
            LOGGER.warning("Failed to batch-remove node containers during clear()", exc_info=True)
            failed_nodes = set(self.nodes)
        # Wipe node data directories (node.pid is None after remove() so no container access)
        for n in list(self.nodes.values()):
            if n.name in failed_nodes:
                # a container that survived removal may still be writing to these dirs
                continue
            n.clear()
        if failed_nodes:
            raise RuntimeError(
                f"clear() kept data of {sorted(failed_nodes)}: their containers were not removed"
            )

    def remove(
        self, node=None, wait_other_notice=False, other_nodes=None, remove_node_dir=True,
        keep_monitoring=False,
    ):
        """Remove the cluster or a single node: stop containers, remove networks."""
        if node is not None:
            # Let the base class do orderly teardown first (removes from
            # self.nodes, honours wait_other_notice, calls node.stop()).
            # Only then force-remove the container to clean up any
            # residual process/volumes.
            super(ScyllaPodmanCluster, self).remove(
                node=node,
                wait_other_notice=wait_other_notice,
                other_nodes=other_nodes,
                remove_node_dir=False,
            )
            if not node.remove():
                # a surviving container still uses its bind-mounted node dir
                raise RuntimeError(f"remove() kept {node.name}'s dir: its container was not removed")
            if remove_node_dir:
                self.remove_dir_with_retry(node.get_path())
        else:
            # Full cluster removal: remove all containers and networks.
            # Wrap each step in try/except to ensure we always attempt network
            # cleanup, even if earlier steps fail.
            try:
                failed_nodes = self._batch_remove_nodes(self.nodes.values())
            except Exception:
                LOGGER.warning("Failed to batch-remove node containers during remove()", exc_info=True)
                failed_nodes = set(self.nodes)
            # Stop the shared log streams -- final teardown,
            # otherwise this cluster leaks a background thread per process.
            if self._log_manager:
                try:
                    self._log_manager.stop_all()
                except Exception:
                    LOGGER.warning(
                        "Failed to stop log manager during remove()",
                        exc_info=True,
                    )
            removed = False
            try:
                if failed_nodes:
                    # surviving containers still use their bind-mounted node dirs
                    raise RuntimeError(
                        f"remove() kept the cluster dir: containers of {sorted(failed_nodes)} were not removed"
                    )
                super(ScyllaPodmanCluster, self).remove(
                    node=None,
                    wait_other_notice=wait_other_notice,
                    other_nodes=other_nodes,
                    remove_node_dir=remove_node_dir,
                    keep_monitoring=keep_monitoring,
                )
                removed = True
            finally:
                if not removed and not keep_monitoring:
                    # stop() never ran, and destroy_networks() would orphan Grafana/Alertmanager.
                    try:
                        self._reconnect_monitoring_stack()
                        if self.monitoring_stack:
                            self.monitoring_stack.stop()
                    except Exception:
                        LOGGER.warning("Failed to stop monitoring during remove()", exc_info=True)
                if self.network_topology:
                    try:
                        if keep_monitoring:
                            self._detach_kept_monitoring()
                        self.network_topology.destroy_networks()
                    except Exception:
                        LOGGER.warning(
                            "Failed to destroy podman networks during remove()",
                            exc_info=True,
                        )

    def _update_config(self, install_dir=None):
        """Persist podman and network topology config to cluster.conf."""
        node_list = [node.name for node in list(self.nodes.values())]
        seed_list = [node.name for node in self.seeds]
        filename = os.path.join(self.get_path(), "cluster.conf")

        cluster_config = {
            "name": self.name,
            "nodes": node_list,
            "seeds": seed_list,
            "partitioner": self.partitioner,
            "config_options": self._config_options,
            "dse_config_options": self._dse_config_options,
            "log_level": getattr(self, "_Cluster__log_level", "INFO"),
            "use_vnodes": self.use_vnodes,
            "id": self.id,
            "ipprefix": self.ipprefix,
            "docker_image": self.podman_image,
            "podman_cluster": True,
            "pinning": self.pinning,
            # saved outside network_topology so they survive until populate() creates it
            "inter_rack_delay_ms": self.inter_rack_delay_ms,
            "inter_dc_delay_ms": self.inter_dc_delay_ms,
            "packet_loss_percent": self.packet_loss_percent,
            **self._monitoring_config(),
        }
        if self.network_topology:
            cluster_config["network_topology"] = self.network_topology.to_dict()

        with open(filename, "w", encoding="utf-8") as f:
            YAML().dump(cluster_config, f)

    def network_cluster_name(self):
        """Cluster name used in network names; includes the ccm dir so same-named clusters don't collide."""
        dir_name = os.path.basename(os.path.dirname(self.get_path())).lstrip(".")
        return f"{dir_name}-{self.name}"

    def remove_dir_with_retry(self, path):
        """Use podman to fix permissions before removing directories."""
        _busybox_chmod(path, "/node", "777", "remove_dir_with_retry chmod")
        super(ScyllaPodmanCluster, self).remove_dir_with_retry(path)

    @staticmethod
    def is_docker():
        return True

    @staticmethod
    def is_podman():
        return True


class ScyllaPodmanNode(ScyllaNode):
    """A ScyllaDB node running in a podman container with topology-aware networking."""

    _STATUS_CACHE_TTL = 5

    def __init__(self, *args, **kwargs):
        kwargs["save"] = False
        self.share_directories = [
            "data",
            "commitlogs",
            "hints",
            "view_hints",
            "saved_caches",
            "keys",
            "logs",
            "workdir",  # bind-mounted so scylla user can write cql.m maintenance socket
        ]
        super(ScyllaPodmanNode, self).__init__(*args, **kwargs)
        self.base_data_path = "/usr/lib/scylla"
        self.local_base_data_path = os.path.join(self.get_path(), "data")
        self.local_yaml_path = os.path.join(self.get_path(), "conf")
        dir_name = os.path.basename(os.path.dirname(self.cluster.get_path())).lstrip(".")
        self.podman_name = "-".join(
            [
                _sanitize_podman_name(dir_name),
                _sanitize_podman_name(self.cluster.name),
                _sanitize_podman_name(self.name),
            ]
        )
        self.jmx_port = "7199"
        self._host_pid = None
        self._fresh_container = False
        self._last_status_check = 0.0
        self._cached_nodetool_support = {}
        self._cached_supervisor_programs = None
        # References to cluster-level managers (set after cluster init)
        self._log_manager = getattr(self.cluster, "_log_manager", None)

    def get_container_client(self):
        """Return the shared PodmanClient used for all container operations."""
        return _get_podman_client()

    def _supervisor_program_names(self):
        if self.pid is None:
            return set()
        # Return cached result if available (program names don't change
        # during the lifetime of a container).
        if self._cached_supervisor_programs is not None:
            return self._cached_supervisor_programs
        returncode, stdout, stderr = self.get_container_client().exec_command(
            self.pid, ["supervisorctl", "status"]
        )
        # Images since scylla ff2df292c6 have no supervisord: scylla is the
        # container's main process.  127 = command not found in the container.
        if returncode == 127:
            self._cached_supervisor_programs = set()
            return self._cached_supervisor_programs
        # supervisorctl status exits with code 1 whenever any process is not
        # RUNNING (e.g. STOPPED after a graceful stop).  The output is still
        # valid program-list output, so parse it regardless of returncode.
        # Only bail out if stdout is completely empty (podman exec failed).
        if not stdout.strip():
            return set()
        programs = {
            line.split()[0]
            for line in stdout.splitlines()
            if line.strip() and ":" not in line.split()[0]
        }
        if programs:
            self._cached_supervisor_programs = programs
        return programs

    def _uses_supervisor(self):
        """False only once supervisorctl is confirmed missing (scylla is the container's main process).

        A failed probe (container stopped, transient exec error) is not proof of
        absence, so it keeps the supervisor path rather than acting on the container.
        """
        self._supervisor_program_names()
        if self._cached_supervisor_programs is None and self.pid is not None:
            # the probe failed: a stopped container has no supervisord to talk to
            # on any image (and a reopened ccm can't probe one), so it gets the
            # container path; a running or unknown one keeps the supervisor path
            return self._container_status() not in _STOPPED_STATES
        return self._cached_supervisor_programs != set()

    def _container_status(self):
        client = self.get_container_client()
        # shortcut: one retry covers transient inspect failures (DB lock), as in create_container().
        status = client.get_container_status(self.pid) or client.get_container_status(self.pid)
        # a removed container is down for good; only an unexplained inspect failure is unknown
        if status is None and client.container_missing(self.pid):
            return "removed"
        return status

    def _scylla_service_name(self):
        programs = self._supervisor_program_names()
        if "scylla" in programs:
            return "scylla"
        return "scylla-server"

    def _jmx_service_name(self):
        programs = self._supervisor_program_names()
        if "scylla-jmx" in programs:
            return "scylla-jmx"
        return None

    @property
    def has_jmx(self):
        return self._jmx_service_name() is not None

    def _prepare_bind_mounts(self):
        _make_path_container_writable(self.local_yaml_path)

    @staticmethod
    def _cpuset_str(cpus):
        return ",".join(str(c) for c in cpus)

    def _pinning_scylla_args(self, args):
        """Adjust Scylla command-line args for CPU pinning.

        When pinning is active for this node:
        - Inject ``--cpuset`` so Scylla binds to the assigned cores.
        - Remove ``--overprovisioned`` (the whole point of pinning is
          dedicated cores, so overprovisioned mode is wrong).
        - Add ``--io-setup 0`` to skip iotune and provide an
          ``io_properties.yaml`` file with tuning appropriate for the
          number of pinned cores.

        Returns a new args list (the original is not mutated).
        """
        assignments = getattr(self.cluster, "_cpu_assignments", {})
        cpus = assignments.get(self.name)
        if not cpus:
            return args

        args = list(args)  # don't mutate caller

        # Strip options we set below (space- or '='-separated, e.g. from SCYLLA_EXT_OPTS);
        # seastar also refuses --io-properties together with --io-properties-file.
        overridden = ("--cpuset", "--io-setup", "--io-properties-file", "--io-properties")
        cleaned_args = []
        skip_next = False
        for arg in args:
            if skip_next:
                skip_next = False
                if not arg.startswith("--"):
                    continue
            if arg in overridden:
                skip_next = True
                continue
            if arg.startswith(tuple(o + "=" for o in overridden)):
                continue
            cleaned_args.append(arg)
        args = cleaned_args

        args.extend(["--cpuset", self._cpuset_str(cpus)])

        # Remove --overprovisioned (may appear as "--overprovisioned 1"
        # after filter_args conversion)
        while "--overprovisioned" in args:
            idx = args.index("--overprovisioned")
            # Remove flag and its value if the next element looks like
            # a value (not a flag)
            if idx + 1 < len(args) and not args[idx + 1].startswith("--"):
                del args[idx : idx + 2]
            else:
                del args[idx]

        # Write io_properties.yaml (in the bind-mounted /etc/scylla) and point Scylla at it.
        self._write_io_properties(len(cpus))
        args.extend(["--io-setup", "0", "--io-properties-file", "/etc/scylla/io_properties.yaml"])

        return args

    def _write_io_properties(self, num_cpus):
        """Write an io_properties.yaml tuned for *num_cpus* pinned cores.

        The file is written into the node's conf directory which is
        bind-mounted to ``/etc/scylla`` inside the container.  The
        values are deliberately generous so that Scylla does not
        throttle itself unnecessarily in a test/dev environment.

        Returns the host-side path to the file.
        """
        # Use generous values: 100k IOPS per core, 1 GB/s bandwidth per core.
        # These are intentionally high to prevent Scylla from throttling I/O
        # in a test environment where we want maximum throughput.
        mountpoint = getattr(self, "base_data_path", "/usr/lib/scylla")
        io_props = {
            "disks": [
                {
                    "mountpoint": mountpoint,
                    "read_iops": 100000 * num_cpus,
                    "read_bandwidth": 1073741824 * num_cpus,
                    "write_iops": 100000 * num_cpus,
                    "write_bandwidth": 1073741824 * num_cpus,
                }
            ]
        }
        io_props_path = os.path.join(self.local_yaml_path, "io_properties.yaml")
        yaml = YAML()
        yaml.default_flow_style = False
        with open(io_props_path, "w", encoding="utf-8") as f:
            yaml.dump(io_props, f)
        return io_props_path

    def _get_directories(self):
        dirs = {}
        for dir_name in self.share_directories + ["conf"]:
            dirs[dir_name] = os.path.join(self.get_path(), dir_name)
        return dirs

    def is_scylla(self):
        return True

    @staticmethod
    def is_docker():
        return True

    @staticmethod
    def is_podman():
        return True

    def read_scylla_yaml(self):
        conf_file = os.path.join(self.get_conf_dir(), common.SCYLLA_CONF)
        with open(conf_file, "r", encoding="utf-8") as f:
            return YAML().load(f)

    def update_yaml(self):
        """Copy image config from the cluster cache, then apply podman-specific settings.

        The cluster-level cache (``_image_conf_cache/``) is populated on first
        use via a single throw-away container (see
        ``ScyllaPodmanCluster._get_image_conf_cache_dir``).  Subsequent nodes
        copy from that cache directory instead of spawning their own container,
        reducing O(N) container spawns to O(1).
        """
        if not os.path.exists(os.path.join(self.local_yaml_path, "scylla.yaml")):
            cache_dir = self.cluster._get_image_conf_cache_dir()
            _copy_conf_dir(cache_dir, self.local_yaml_path)
        self._ensure_log_file()
        super(ScyllaPodmanNode, self).update_yaml()

        conf_file = os.path.join(self.get_conf_dir(), common.SCYLLA_CONF)
        data = self.read_scylla_yaml()

        # Get the node's rack IP from the network topology
        node_ip = self._get_rack_ip()

        # ScyllaDB addresses
        data["listen_address"] = node_ip
        data["broadcast_address"] = node_ip
        data["rpc_address"] = "0.0.0.0"
        data["broadcast_rpc_address"] = node_ip
        data["api_address"] = "0.0.0.0"

        if "alternator_port" in data or "alternator_https_port" in data:
            data["alternator_address"] = "0.0.0.0"

        # Data directories inside the container
        data["data_file_directories"] = [os.path.join(self.base_data_path, "data")]
        data["commitlog_directory"] = os.path.join(self.base_data_path, "commitlogs")
        data["log_directory"] = os.path.join(self.base_data_path, "logs")
        for directory in ["hints", "view_hints", "saved_caches"]:
            data[f"{directory}_directory"] = os.path.join(
                self.base_data_path, directory
            )

        # Override workdir to a container-internal path that the scylla user
        # can write to.  The parent update_yaml() sets workdir,W to the
        # host-side node directory (which doesn't exist in the container).
        # We can't use base_data_path itself (/usr/lib/scylla) because it is
        # owned by root:root 0755 inside the image — the scylla user cannot
        # create the cql.m maintenance socket there.  Instead, use the
        # dedicated "workdir/" subdirectory which is bind-mounted from the
        # host and chowned to the scylla user by _prepare_bind_mounts.
        data["workdir,W"] = os.path.join(self.base_data_path, "workdir")

        # Cert/key paths in server_encryption_options and client_encryption_options
        # are written as cluster-level host paths (see enable_ssl() /
        # enable_internode_ssl()), which live outside anything bind-mounted
        # into this node's container. Copy the referenced files into this
        # node's own keys/ dir (which IS mounted) and rewrite the paths to
        # the container-internal location.
        def _remap_cert_paths_for_container(options):
            if not options:
                return
            keys_dir_path = os.path.join(self.get_path(), "keys")
            os.makedirs(keys_dir_path, exist_ok=True)
            for key, file_path in list(options.items()):
                if isinstance(file_path, str) and os.path.isfile(file_path):
                    file_name = os.path.split(file_path)[1]
                    copyfile(src=file_path, dst=os.path.join(keys_dir_path, file_name))
                    options[key] = os.path.join(self.base_data_path, "keys", file_name)

        _remap_cert_paths_for_container(data.get("server_encryption_options", {}))
        _remap_cert_paths_for_container(data.get("client_encryption_options", {}))
        _remap_cert_paths_for_container(data.get("alternator_encryption_options", {}))

        with open(conf_file, "w", encoding="utf-8") as f:
            YAML().dump(data, f)

    def _get_rack_ip(self):
        """Get this node's IP from the cluster's network topology."""
        if self.cluster.network_topology:
            if self.name not in self.cluster.network_topology.node_assignments:
                raise NotImplementedError(
                    f"Cannot add node {self.name}: podman clusters have a fixed "
                    "topology set at populate(); growing a rack is not supported"
                )
            return self.cluster.network_topology.get_node_ip(self.name)
        # Fallback
        return self.network_interfaces["storage"][0]

    def _container_spec(self, args):
        """Return (command, cpuset_cpus, args_hash) for this node's container.

        The hash covers everything frozen into the container at creation, so
        a restart with different start args can detect it must recreate.
        """
        seed_args = []
        if self.name != self.cluster.seeds[0].name:
            seeds = [s.network_interfaces["storage"][0] for s in self.cluster.seeds if s is not self]
            seed_args = ["--seeds", ",".join(seeds)]
        command = [*seed_args, *args]
        cpu_assignments = getattr(self.cluster, "_cpu_assignments", {})
        pinned_cpus = cpu_assignments.get(self.name)
        cpuset_cpus = ",".join(str(c) for c in pinned_cpus) if pinned_cpus else None
        spec = json.dumps([self.cluster.podman_image, command, cpuset_cpus, _CONTAINER_ENV])
        return command, cpuset_cpus, hashlib.sha256(spec.encode()).hexdigest()

    def create_container(self, args):
        """Create and start the podman container for this node.

        The container is connected to its rack network with a static IP.
        After creation, IP routes and tc rules are set up.  A running
        container is reused only if its start args are unchanged.
        """
        client = _get_podman_client()
        command, cpuset_cpus, args_hash = self._container_spec(args)
        if self.pid:
            # Verify the container is still alive.  If it was killed
            # externally (OOM, ``podman stop``, etc.) we need to clear
            # the stale pid so a fresh container can be created.
            # shortcut: one retry covers transient inspect failures (DB lock), not a long outage.
            status = client.get_container_status(self.pid) or client.get_container_status(self.pid)
            if status == "running":
                labels = client.get_container_labels(self.pid) or client.get_container_labels(self.pid)
                if labels.get(_ARGS_HASH_LABEL) == args_hash:
                    return
                LOGGER.info("Start args changed for %s; recreating container", self.name)
            else:
                # a stopped node without supervisord leaves an exited container behind
                log = LOGGER.info if status == "exited" else LOGGER.warning
                log(
                    "Container %s for node %s is no longer running (status: %s); "
                    "will recreate",
                    self.pid,
                    self.name,
                    status or "not found",
                )
            # without supervisord the container's own log is the only copy of
            # that run's output: pull the unstreamed rest before removing it
            if status in ("exited", "stopped") and self._log_manager:
                self._log_manager.drain_stream(self.pid, self.logfilename())
            # Clean up the old container
            _remove_named_container_if_safe(
                self.pid, allow_remove_current_running=True, own_mount=self.local_yaml_path
            )
            self._cached_supervisor_programs = None
            if self._log_manager:
                self._log_manager.stop_stream(self.pid)
            self.pid = None

        if not self.cluster.network_topology:
            raise RuntimeError(
                f"Cannot create container for {self.name}: "
                f"cluster network topology is not initialized"
            )

        # Networks were created during populate() and verified there;
        # no need to re-inspect them during container creation.

        node_ip = self._get_rack_ip()
        network_name = self.cluster.network_topology.get_node_network(self.name)

        # All configuration is already in place on the host before this point:
        # update_yaml() wrote scylla.yaml (addresses, seeds, rack/DC) during
        # populate().  The bind mount below makes it visible inside the
        # container.  Supervisord starts Scylla automatically; no
        # stop/start cycle is needed.
        scylla_yaml = self.read_scylla_yaml()
        # Do not publish Alternator to fixed host ports. Each node already has a
        # stable per-rack container IP; host-port publishing would collide when
        # multiple nodes enable Alternator in the same cluster.

        self._prepare_bind_mounts()

        volumes = self._container_volumes()

        existing_container = _remove_named_container_if_safe(
            self.podman_name,
            allow_reuse_current_running=True,
            own_mount=self.local_yaml_path,
        )
        if existing_container is not None and (
            _container_owner_labels(existing_container).get(_ARGS_HASH_LABEL) != args_hash
        ):
            LOGGER.info("Start args changed for %s; recreating container", self.name)
            _remove_named_container_if_safe(
                self.podman_name,
                allow_remove_current_running=True,
                own_mount=self.local_yaml_path,
            )
            existing_container = None
        if existing_container is not None:
            self.pid = existing_container.get("Id", self.podman_name)
            # Reset caches, same as the recreate/error-cleanup paths below.
            self._cached_supervisor_programs = None
            self._cached_nodetool_support = {}
            self._last_status_check = 0.0
            self.network_interfaces = {
                k: (node_ip, v[1]) for k, v in list(self.network_interfaces.items())
            }
            return

        # Start the container.  All configuration is bind-mounted; supervisord
        # starts Scylla with the correct settings immediately.
        try:
            self.pid = client.run_container(
                image=self.cluster.podman_image,
                name=self.podman_name,
                volumes=volumes,
                network=network_name,
                ip=node_ip,
                labels={**_resource_labels(), _ARGS_HASH_LABEL: args_hash},
                cpuset_cpus=cpuset_cpus,
                command=command,
                env=_CONTAINER_ENV,
            )
        except ContainerClientError as exc:
            raise RuntimeError(
                f"Failed to create podman container {self.podman_name}: {exc}"
            )

        self._fresh_container = True
        self._last_status_check = 0.0  # invalidate status cache after state change
        self._ensure_log_file()

        try:
            # Update network interfaces with the actual rack IP.
            self.network_interfaces = {
                k: (node_ip, v[1]) for k, v in list(self.network_interfaces.items())
            }

            # Set up cross-rack routes as soon as the container's network
            # namespace is available — before Scylla's first gossip attempt
            # (~0.3 s after start).  Scylla retries gossip if the route is not
            # ready on the very first attempt, so the exact ordering is not
            # critical, but setting routes early minimises unnecessary retries.
            self._setup_routes()
            # a node started directly (not via start_nodes()) must not come back unshaped
            self._apply_tc_rules()

        except Exception:
            LOGGER.error(
                "Container setup failed for %s, cleaning up container %s",
                self.name, self.pid,
            )
            self._cached_supervisor_programs = None
            self._cached_nodetool_support = {}
            if self._log_manager and self.pid:
                self._log_manager.stop_stream(self.pid)
            if self.pid:
                client.remove_container(self.pid, force=True, volumes=True)
                self.pid = None
            raise


    def _container_volumes(self):
        # /tmp is excluded from SELinux relabeling by run_container() (shared
        # system path; some policies refuse it, and it's used by other processes).
        volumes = {
            self.local_yaml_path: "/etc/scylla",
            "/tmp": "/tmp",
        }
        for d in self.share_directories:
            volumes[os.path.join(self.get_path(), d)] = os.path.join(self.base_data_path, d)
        return volumes

    def _setup_routes(self):
        """Add IP routes inside the container for cross-rack connectivity.

        All routes are added in a single ``nsenter`` + ``sh -c`` call (instead
        of one ``nsenter`` per route) to minimise subprocess overhead.
        """
        if not self.cluster.network_topology:
            return

        routes = self.cluster.network_topology.get_routes_for_node(self.name)
        if not routes:
            return

        # Resolve the host PID with retries — the container's init-process
        # PID may not be assigned immediately after podman run -d returns.
        host_pid = None
        for _ in range(10):
            try:
                host_pid = _get_container_host_pid(self.pid)
                break
            except RuntimeError:
                time.sleep(0.5)
        if host_pid is None:
            raise RuntimeError(
                f"Container {self.pid} did not become ready within 5s"
            )
        self._host_pid = int(host_pid)

        # "&&" so an earlier failed route isn't masked by a later success.
        route_script = " && ".join(
            f"ip route add {shlex.quote(dest)} via {shlex.quote(gw)}" for dest, gw in routes
        )
        full_cmd = [
            "nsenter", "-t", str(host_pid), "--user", "--net",
            "sh", "-c", route_script,
        ]
        res = run(full_cmd, stdout=PIPE, stderr=PIPE, text=True)
        if res.returncode != 0:
            raise RuntimeError(
                "Failed to add %d route(s) in %s: %s"
                % (len(routes), self.name, res.stderr.strip())
            )

    def _apply_tc_rules(self):
        """Apply tc/netem rules for latency simulation.

        Uses ``nsenter`` to run the host's ``tc`` binary in the container's
        network namespace.  This avoids requiring ``iproute-tc`` inside the
        container image.

        On restart (container still alive from previous start), the old rules
        are removed first so the new rules can be applied cleanly.
        """
        if not self.cluster.network_topology:
            return

        tc_commands = self.cluster.network_topology.build_tc_commands(self.name)
        # with no rules configured, still delete any a previous (possibly other-process) apply installed
        if len(self.cluster.network_topology.rack_networks) <= 1:
            return

        # Remove any existing root qdisc so we can re-apply rules cleanly
        # (e.g. on restart when the container was not recreated).
        # Failure is expected on first start (no qdisc to delete).
        # Build the full tc script and apply it in a single nsenter call.
        script_parts = [
            f"tc qdisc del dev {_net_interface()} root 2>/dev/null || true",
        ]
        script_parts.extend(tc_commands)

        # Fail fast: "&&" (not ";") so a failing command stops the script
        # instead of being masked by the final command's exit code.
        script = " && ".join(script_parts)

        host_pid = getattr(self, "_host_pid", None)
        if host_pid is not None:
            full_cmd = [
                "nsenter", "-t", str(host_pid), "--user", "--net",
                "sh", "-c", script,
            ]
            res = run(full_cmd, stdout=PIPE, stderr=PIPE, text=True)
        else:
            res = _nsenter_net_run(
                self.pid,
                ["sh", "-c", script],
            )
        if res.returncode != 0:
            raise RuntimeError(
                f"Failed to apply tc rules in {self.name}: {res.stderr}"
            )

    def service_start(self, service_name):
        client = self.get_container_client()
        # Clear any FATAL/EXITED state so supervisord will accept the start
        # command.  After an ungraceful stop (kill -9) the process lands in
        # FATAL and supervisorctl refuses a plain "start" until cleared.
        status = self.service_status(service_name)
        if status and status.upper() in ("FATAL", "EXITED", "BACKOFF"):
            client.exec_command(self.pid, ["supervisorctl", "clear", service_name])
        # Retry up to 30s in case supervisord isn't ready yet (fresh
        # container just started by podman run -d).
        for attempt in range(30):
            returncode, stdout, stderr = client.exec_command(
                self.pid, ["supervisorctl", "start", service_name]
            )
            if returncode == 0:
                self._last_status_check = 0.0  # invalidate status cache
                return
            if attempt == 29:
                LOGGER.debug(stdout)
                raise RuntimeError(
                    f"service {service_name} failed to start in {self.name}: {stderr}"
                )
            time.sleep(1)

    def service_stop(self, service_name):
        # Pre-check: if the service is already stopped/exited/fatal, return
        # early to make stop idempotent.
        current_status = self.service_status(service_name)
        if current_status.upper() in ("STOPPED", "EXITED", "FATAL", "DOWN"):
            LOGGER.debug(
                "service %s in %s already %s; skipping stop",
                service_name, self.name, current_status,
            )
            return
        if not self._uses_supervisor():
            # same grace period supervisord's stopwaitsecs gave scylla
            self.get_container_client().stop_container(self.pid, timeout=900)
            self._last_status_check = 0.0
            # stop_container() only logs failures: require a confirmed stop
            status = self._container_status()
            if status not in _STOPPED_STATES:
                raise RuntimeError(
                    f"service {service_name} failed to stop in {self.name} (container status: {status})"
                )
            return
        returncode, stdout, stderr = self.get_container_client().exec_command(
            self.pid, ["supervisorctl", "stop", service_name]
        )
        if returncode != 0:
            LOGGER.debug(stdout)
            raise RuntimeError(
                f"service {service_name} failed to stop in {self.name}: {stderr}"
            )
        self._last_status_check = 0.0  # invalidate status cache

    def service_status(self, service_name):
        if self.pid is None:
            return "DOWN"
        if not self._uses_supervisor():
            # scylla is the container's main process: its state is the container's
            status = self._container_status()
            if status is None:
                return "UNKNOWN"  # not DOWN: service_stop() must not skip a node it can't see
            if status == "removed":
                return "DOWN"
            return "RUNNING" if status == "running" else status.upper()
        returncode, stdout, stderr = self.get_container_client().exec_command(
            self.pid, ["supervisorctl", "status", service_name]
        )
        if returncode == 127:  # the discovery probe failed transiently; now we know
            self._cached_supervisor_programs = set()
            return self.service_status(service_name)
        # supervisorctl status <name> exits with 1 when the process exists but
        # is not RUNNING (e.g. STOPPED/EXITED/FATAL).  The second token on
        # stdout is still the status string we need.  Only fall back to DOWN
        # when podman exec itself failed (empty stdout).
        parts = stdout.split()
        if len(parts) > 1:
            return parts[1]
        LOGGER.debug("service %s failed to get status in %s: %s", service_name, self.name, stderr)
        return "DOWN"

    def _ensure_log_file(self):
        """Create an empty logs/system.log so grep_log/watch_log_for don't crash
        or hang on a missing file (--log-to-stdout means nothing writes it)."""
        log_path = self.logfilename()
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        if not os.path.exists(log_path):
            open(log_path, "a").close()

    def _ensure_log_stream(self):
        """Start on-demand `podman logs -f` streaming into system.log (idempotent)."""
        self._ensure_log_file()
        if self._log_manager and self.pid:
            self._log_manager.start_stream(self.pid, self.logfilename())

    def grep_log(self, expr, filter_expr=None, filename='system.log', from_mark=None, max_matches=None):
        # system.log is streamed on demand; without this it is empty until a watch_log_for.
        if filename == 'system.log':
            self._ensure_log_stream()
        return super(ScyllaPodmanNode, self).grep_log(
            expr, filter_expr=filter_expr, filename=filename, from_mark=from_mark, max_matches=max_matches
        )

    def mark_log(self, filename='system.log'):
        if filename == 'system.log':
            self._ensure_log_stream()
        return super(ScyllaPodmanNode, self).mark_log(filename=filename)

    def watch_log_for(self, exprs, from_mark=None, timeout=600, process=None,
                      verbose=False, filename='system.log', polling_interval=0.01):
        # start log streaming on demand
        if filename == 'system.log':
            self._ensure_log_stream()
        return super(ScyllaPodmanNode, self).watch_log_for(
            exprs, from_mark=from_mark, timeout=timeout, process=process,
            verbose=verbose, filename=filename, polling_interval=polling_interval,
        )

    def _rest_api_get(self, path, timeout=10):
        """GET a Scylla REST API path via curl inside the container.
        The host cannot reach container IPs in rootless podman."""
        if self.pid is None:
            return None
        returncode, stdout, stderr = self.get_container_client().exec_command(
            self.pid,
            ["curl", "-sf", "--max-time", str(int(timeout)),
             f"http://localhost:{self.api_port}{path}"],
            timeout=timeout + 5,
        )
        return stdout if returncode == 0 else None

    def _rest_api_json(self, path, timeout=10):
        body = self._rest_api_get(path, timeout=timeout)
        if body is None:
            return None
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            LOGGER.warning("Unexpected REST response from %s%s: %r", self.name, path, body)
            return None

    def hostid(self, timeout=60, force_refresh=False):
        if self.node_hostid and not force_refresh:
            return self.node_hostid
        hostid = self._rest_api_json("/storage_service/hostid/local", timeout=min(timeout, 30))
        if hostid is not None:
            self.node_hostid = hostid
        return self.node_hostid

    def watch_rest_for_alive(self, nodes, timeout=120, wait_normal_token_owner=True):
        """Same checks as ScyllaNode.watch_rest_for_alive, but via in-container curl."""
        nodes_tofind = nodes if isinstance(nodes, list) else [nodes]
        tofind = set(node.address() for node in nodes_tofind)
        tofind_host_id_map = dict((node.address(), node.hostid()) for node in nodes_tofind)
        endtime = time.time() + timeout
        while time.time() < endtime:
            live = set(self._rest_api_json("/gossiper/endpoint/live") or [])
            live -= set(self._rest_api_json("/storage_service/nodes/joining") or [])
            if tofind.issubset(live):
                have_no_tokens = {
                    addr for addr in tofind
                    if not self._rest_api_json(f"/storage_service/tokens/{addr}")
                }
                if not have_no_tokens:
                    if not wait_normal_token_owner:
                        return
                    host_id_map = {
                        r["key"]: r["value"]
                        for r in self._rest_api_json("/storage_service/host_id") or []
                    }
                    normal = {
                        addr for addr, hid in host_id_map.items()
                        if addr in tofind_host_id_map
                        and (hid == tofind_host_id_map[addr] or not tofind_host_id_map[addr])
                    }
                    tofind -= normal
                    if not tofind:
                        return
            time.sleep(0.1)
        raise TimeoutError(f"watch_rest_for_alive() timeout after {timeout} seconds")

    def wait_for_binary_interface(self, **kwargs):
        timeout = kwargs.get("timeout", 420)
        process = kwargs.get("process")
        start = time.time()

        def remaining_timeout():
            return max(0.0, timeout - (time.time() - start))

        binary_itf = self.network_interfaces["binary"]
        container_id = self.pid
        client = self.get_container_client()

        def is_binary_interface_listening():
            if process is not None:
                if process.poll() is not None:
                    raise NodeError(
                        f"Container {self.name} exited (rc={process.returncode}) "
                        f"before CQL interface became ready"
                    )
            if container_id is None:
                return False
            returncode, stdout, stderr = client.exec_command(
                container_id,
                ["bash", "-c", f"echo > /dev/tcp/{binary_itf[0]}/{binary_itf[1]}"],
                timeout=5,
            )
            return returncode == 0

        # short initial delay before probing, scaled with cluster size
        n = len(self.cluster.nodes)
        first = min(3.0 + n * 0.1, 30.0)
        step = min(1.0 + n * 0.05, 5.0)
        remaining = remaining_timeout()
        if not common.wait_for(func=is_binary_interface_listening, timeout=remaining, first=first, step=step):
            raise TimeoutError(
                f"Binary interface {binary_itf[0]}:{binary_itf[1]} did not start listening within {timeout} seconds"
            )

    def show(self, only_status=False, show_cluster=True):
        self._update_podman_status()
        indent = " " * (len(self.name) + 2)
        print(f"{self.name}: {self.__get_status_string()}")
        if not only_status:
            if show_cluster:
                print(f"{indent}cluster={self.cluster.name}")
            print(f"{indent}auto_bootstrap={self.auto_bootstrap}")
            if self.network_interfaces["binary"] is not None:
                print(f"{indent}binary={self.network_interfaces['binary']}")
            print(f"{indent}storage={self.network_interfaces['storage']}")
            print(f"{indent}jmx_port={self.jmx_port}")
            print(f"{indent}remote_debug_port={self.remote_debug_port}")
            print(f"{indent}initial_token={self.initial_token}")
            if self.data_center:
                print(f"{indent}data_center={self.data_center}")
            if self.rack:
                print(f"{indent}rack={self.rack}")
            if self.pid:
                print(f"{indent}pid={self.pid}")

    def __get_status_string(self):
        if self.status == Status.UNINITIALIZED:
            return f"{Status.DOWN} (Not initialized)"
        return self.status

    def _update_config(self):
        dir_name = self.get_path()
        if not os.path.exists(dir_name):
            return
        filename = os.path.join(dir_name, "node.conf")
        values = {
            "name": self.name,
            "status": self.status,
            "auto_bootstrap": self.auto_bootstrap,
            "interfaces": self.network_interfaces,
            "jmx_port": self.jmx_port,
            "docker_id": self.pid,  # reuse docker_id key for compat
            "podman_id": self.pid,
            "podman_name": self.podman_name,
            "install_dir": "",
            "config_options": getattr(self, "_Node__config_options", {}),
        }
        if self.initial_token is not None:
            values["initial_token"] = self.initial_token
        if self.remote_debug_port:
            values["remote_debug_port"] = self.remote_debug_port
        if self.data_center:
            values["data_center"] = self.data_center
        if self.rack:
            values["rack"] = self.rack
        if self.workload is not None:
            values["workload"] = self.workload
        with _NODE_CONF_LOCK, open(filename, "w", encoding="utf-8") as f:
            YAML().dump(values, f)

    @staticmethod
    def filter_args(args):
        """Filter command-line args for podman container compatibility.

        The incoming args list from ScyllaNode.start() begins with
        ``[launch_bin, '--options-file', options_file, ...]``.  We skip
        the launcher preamble and keep the remaining Scylla flags intact,
        except for a tiny set of known launcher-only/incompatible options.

        ``--io-setup 0`` is always injected (or kept) so the entrypoint
        never runs ``scylla_io_setup`` / iotune.  I/O benchmarking is
        inappropriate in a CCM cluster: the data directories are bind-mounted
        from the host, there may be many concurrent nodes, and the results
        would be discarded anyway when the container is removed.
        """
        # Work on a copy to avoid mutating the caller's list
        args = list(args)
        cleaned_args = []
        boolean_args = {"--experimental", "--disable-version-check"}
        drop_flags = {
            "--log-to-stdout",
            "--options-file",
        }
        if "--overprovisioned" in args or any(a.startswith("--overprovisioned=") for a in args):
            # Handle both "--overprovisioned VALUE" and "--overprovisioned=VALUE"
            for idx in range(len(args) - 1, -1, -1):
                if args[idx] == "--overprovisioned":
                    if idx + 1 < len(args) and not args[idx + 1].startswith("--"):
                        del args[idx : idx + 2]
                    else:
                        del args[idx]
                elif args[idx].startswith("--overprovisioned="):
                    del args[idx]
            args += ["--overprovisioned", "1"]

        # Always disable the entrypoint's I/O benchmark (iotune / scylla_io_setup).
        # Normalise any existing --io-setup value to 0, or inject it if absent.
        for idx in range(len(args) - 1, -1, -1):
            if args[idx] == "--io-setup":
                # Remove flag and its (optional) value so we can re-add cleanly.
                if idx + 1 < len(args) and not args[idx + 1].startswith("--"):
                    del args[idx : idx + 2]
                else:
                    del args[idx]
            elif args[idx].startswith("--io-setup="):
                del args[idx]
        args += ["--io-setup", "0"]

        # Find the start of flag arguments (skip the launch binary and
        # --options-file <path> preamble by looking for the first element
        # that starts with '--').
        flag_start = 0
        for i, a in enumerate(args):
            if a.startswith("--"):
                flag_start = i
                break

        i = flag_start
        while i < len(args):
            arg = args[i]
            if not arg.startswith("--"):
                i += 1
                continue
            # Handle --flag=value syntax by splitting on the first '='
            if "=" in arg:
                flag_name, value = arg.split("=", 1)
                i += 1
            elif arg in boolean_args:
                flag_name = arg
                value = ""
                i += 1
            elif i + 1 < len(args) and not args[i + 1].startswith("--"):
                flag_name = arg
                value = args[i + 1]
                i += 2
            else:
                flag_name = arg
                value = ""
                i += 1
            if flag_name == "--developer-mode" and value == "true":
                value = "1"
            if flag_name in drop_flags:
                continue
            if flag_name.startswith("--"):
                cleaned_args.append(flag_name)
                if value:
                    cleaned_args.append(value)
        return cleaned_args

    def _start_scylla(
        self,
        args,
        marks,
        update_pid,
        wait_other_notice,
        wait_normal_token_owner,
        wait_for_binary_proto,
        ext_env,
    ):
        if getattr(self.cluster, "pinning", False):
            self.cluster._refresh_cpu_assignments()

        args = self.filter_args(args)
        args = self._pinning_scylla_args(args)
        if ext_env:
            LOGGER.warning(
                "ext_env (SCYLLA_EXT_ENV) is not supported for podman clusters; "
                "environment settings will be ignored"
            )
        self.create_container(args)
        # Persist the id now: a failed start never flips status to UP, and a later
        # process would otherwise refuse the still-running container (owner-PID check).
        self._update_config()

        # Log streaming is on-demand, started when a watch_log_for_* method
        # is called.  Skipping here avoids one ``podman logs -f`` subprocess
        # per container.

        # supervisord auto-starts Scylla in fresh containers, so no explicit
        # service_start is needed here.  Only restarted containers (after
        # do_stop) need manual start; without supervisord a stopped container
        # was already recreated by create_container().
        if not self._fresh_container and self._uses_supervisor():
            scylla_status = self.service_status(self._scylla_service_name())
            if scylla_status and scylla_status.upper() not in ("RUNNING", "STARTING"):
                self.service_start(self._scylla_service_name())
        self._fresh_container = False

        # Reset cached host ID so it is re-fetched after restart.
        self.node_hostid = None

        # Stored so start_nodes() can pass it to watch_log_for(); the status
        # callback catches a scylla crash while the container stays up.
        self._process_scylla = PodmanProcess(
            self.pid,
            service_status=lambda: self.service_status(self._scylla_service_name()),
        )
        if wait_for_binary_proto:
            self.wait_for_binary_interface(
                from_mark=self.mark, process=self._process_scylla,
                timeout=self.cluster.default_wait_for_binary_proto,
            )
        if wait_other_notice:
            t = self.cluster.default_wait_other_notice_timeout
            for node, mark in marks:
                node.watch_log_for_alive(self, from_mark=mark, timeout=t)
                # same two-way token-owner check as ScyllaNode._start_scylla()
                node.watch_rest_for_alive(self, timeout=t, wait_normal_token_owner=wait_normal_token_owner)
                self.watch_rest_for_alive(node, timeout=t, wait_normal_token_owner=wait_normal_token_owner)
        return self._process_scylla

    def _get_service_pid(self, service_name, warn_prefix=None):
        """Return the in-container PID of *service_name* via supervisorctl, or None.

        Shared by do_stop()/kill()/pause()/resume() (kill is a shell builtin,
        not a binary in the container, so signals go via `bash -c`).
        """
        returncode, stdout, stderr = self.get_container_client().exec_command(
            self.pid, ["supervisorctl", "pid", service_name]
        )
        if returncode == 127:
            self._cached_supervisor_programs = set()
            return None
        if returncode != 0 or not stdout.strip():
            log = LOGGER.warning if warn_prefix else LOGGER.debug
            log(
                "%sfailed to get pid of %s in %s: %s",
                f"{warn_prefix}: " if warn_prefix else "",
                service_name, self.name, stderr,
            )
            return None
        pid = stdout.strip()
        if not pid.isdigit() or pid == "0":
            LOGGER.warning(
                "Unexpected PID value from supervisorctl for %s in %s: %r",
                service_name, self.name, pid,
            )
            return None
        return int(pid)

    def _signal_service(self, service_name, sig_name, warn_prefix=None):
        """Send `sig_name` (e.g. '9', 'STOP', 'CONT') to *service_name*'s process."""
        if self._uses_supervisor():
            pid = self._get_service_pid(service_name, warn_prefix=warn_prefix)
            if pid is not None:
                self.get_container_client().exec_command(
                    self.pid, ["bash", "-c", f"kill -{sig_name} {pid}"]
                )
                return
            # _get_service_pid() caches set() once supervisorctl turns out missing (127)
            if self._cached_supervisor_programs != set():
                return
        if sig_name not in _PID1_SIGNALS:
            LOGGER.warning(
                "%s: scylla is the container's PID 1 and won't die from signal %s; "
                "for a default action the kernel drops it", self.name, sig_name,
            )
        self.get_container_client().kill_container(self.pid, sig_name)

    def do_stop(self, gently=True):
        if not self.pid:
            return
        # stop the log streamer only after scylla stops, so its shutdown lines reach system.log
        try:
            self._stop_scylla(gently)
        finally:
            if self._log_manager:
                if self._cached_supervisor_programs == set():
                    # the container exited: let `logs -f` reach EOF instead of cutting it off
                    self._log_manager.drain_stream(self.pid, self.logfilename())
                else:
                    self._log_manager.stop_stream(self.pid)
        # A decommissioned node never leaves DECOMMISSIONED on its own; stop makes it DOWN.
        if self.status == Status.DECOMMISSIONED:
            self.status = Status.DOWN
            self._update_config()
        self._last_status_check = 0.0  # invalidate status cache

    def _stop_scylla(self, gently):

        if gently:
            jmx_service = self._jmx_service_name()
            if jmx_service:
                self.service_stop(jmx_service)
            self.service_stop(self._scylla_service_name())
        else:
            jmx_service = self._jmx_service_name()
            scylla_service = self._scylla_service_name()
            # kill -9 the service's process directly (kill is a shell
            # builtin, not a binary in the Scylla container), then tell
            # supervisord the service is stopped so autorestart does not
            # kick in after the kill -9.
            self._signal_service(scylla_service, "9")
            self.service_stop(scylla_service)
            if jmx_service:
                self._signal_service(jmx_service, "9")
                self.service_stop(jmx_service)


    def wait_until_stopped(self, wait_seconds=None, marks=None, dump_core=True):
        """Wait until the Scylla service inside the container is no longer running.

        Overrides the parent implementation because self.pid is a container ID
        string (not an OS pid), so os.kill() would crash.  The container itself
        stays alive — only the Scylla process inside supervisord is stopped.
        """
        marks = marks or []
        if wait_seconds is None:
            wait_seconds = 127

        if self.is_running():
            if not common.wait_for(
                func=lambda: not self.is_running(),
                timeout=wait_seconds,
                step=0.5,
            ):
                raise NodeError(f"Problem stopping node {self.name}")

        for node, mark in marks:
            if node != self:
                node.watch_log_for_death(self, from_mark=mark)

    def clear(self, *args, **kwargs):
        # Reclaim ownership of container-written files so the host user can
        # delete them.  Rootless: container uid maps to a subuid, so the host
        # user is "other" and needs write via 777.
        _busybox_chmod(self.get_path(), "/node", "777", f"clear chmod for {self.name}")
        super(ScyllaPodmanNode, self).clear(*args, **kwargs)

    def _detach_container(self):
        """Unhook this node from its container without removing it yet.

        Stops log streaming/event tracking, invalidates container-tied
        caches, and clears self.pid so subsequent is_running()/status calls
        don't try to exec into a container that's about to disappear.

        Returns the ordered list of remove targets to try (container ID
        first, then the deterministic podman name as a fallback).
        """
        if self._log_manager and self.pid:
            self._log_manager.stop_stream(self.pid)
        # Invalidate caches tied to the container — a new container may have
        # different supervisor programs or nodetool support.
        self._cached_supervisor_programs = None
        self._cached_nodetool_support = {}
        container_id = self.pid
        self.pid = None
        self._last_status_check = 0.0  # don't let a cached UP mask the detach
        targets = []
        if container_id:
            targets.append(str(container_id))
        if hasattr(self, "podman_name") and self.podman_name:
            targets.append(self.podman_name)
        return targets

    def _is_safe_remove_target(self, target):
        """False if *target* is our deterministic name but that container isn't ours."""
        if target != getattr(self, "podman_name", None):
            return True
        # the name can be reused by an unrelated container; ours bind-mounts our conf dir
        mounts = (_inspect_container(target) or {}).get("Mounts") or []
        want = os.path.realpath(self.local_yaml_path)
        return any(os.path.realpath(m.get("Source") or "") == want for m in mounts)

    def remove(self):
        # Try to remove by container ID first, then by deterministic podman
        # name as a fallback.  Log and warn on failures — silent swallowing
        # of podman rm errors leads to leaked containers.
        targets = self._detach_container()
        removed = False
        client = self.get_container_client()
        targets = [t for t in targets if self._is_safe_remove_target(t)]
        for target in targets:
            try:
                client.remove_container(target, force=True, volumes=True, check=True)
                removed = True
                break
            except ContainerClientError as exc:
                LOGGER.warning("podman rm -f %s failed: %s", target, exc)
        if not removed and targets:
            LOGGER.error(
                "Failed to remove container for %s using targets %s",
                self.name,
                targets,
            )
        return removed or not targets

    def _start_jmx(self, data):
        jmx_service = self._jmx_service_name()
        if not jmx_service:
            return
        jmx_status = self.service_status(jmx_service)
        if jmx_status and jmx_status.upper() != "RUNNING":
            self.service_start(jmx_service)

    def is_running(self):
        self._update_podman_status()
        return self.status == Status.UP or self.status == Status.DECOMMISSIONED

    def is_live(self):
        self._update_podman_status()
        return self.status == Status.UP

    def _update_podman_status(self):
        # Cache UP and DOWN status for _STATUS_CACHE_TTL seconds to avoid podman DB
        # lock contention when many threads poll concurrently during the
        # final is_running() wait in start().  Still detects process death
        # within the TTL window, unlike permanent caching.
        now = time.time()
        last_check = getattr(self, "_last_status_check", 0.0)
        if now - last_check < self._STATUS_CACHE_TTL:
            return
        self._last_status_check = now

        if self.pid is None:
            if self.status == Status.UP or self.status == Status.DECOMMISSIONED:
                self.status = Status.DOWN
                self._update_config()
            return

        scylla_status = self.service_status(self._scylla_service_name())
        if scylla_status and scylla_status.upper() == "RUNNING":
            new_status = Status.UP
        elif self.status == Status.DECOMMISSIONED or scylla_status == "UNKNOWN":
            return  # an unreadable container state must not mark a live node DOWN
        else:
            new_status = Status.DOWN
        if new_status != self.status:
            self.status = new_status
            self._update_config()

    def _wait_java_up(self, ip_addr, jmx_port):
        return True

    def _update_pid(self, process):
        pass

    def nodetool(self, cmd, capture_output=True, wait=True, timeout=None, verbose=True):
        nodetool = self.get_tool('nodetool')
        nodetool.extend(['-h', 'localhost', '-p', str(self.api_port)])
        nodetool.extend(cmd.split())
        return self._do_run_nodetool(nodetool, capture_output, wait, timeout, verbose)

    def get_tool(self, toolname):
        if self.pid is None:
            raise RuntimeError(f"Cannot run {toolname} on {self.name}: no running container")
        client = self.get_container_client()
        podman_bin = client.runtime_path
        # is_live() reuses the status cache, so tools on an up node (nodetool) add no inspect;
        # not is_running(): DECOMMISSIONED sticks after a kill and would hide the exit
        if (not self._uses_supervisor() and not self.is_live()
                and self._container_status() in _STOPPED_STATES):
            # a stopped node without supervisord has no live container to exec
            # into: run offline tools (sstable*, scrub) in a throwaway one
            cmd = [podman_bin, "run", "--rm", "-i", "--network", "none", "--entrypoint", toolname]
            for host_path, container_path in self._container_volumes().items():
                cmd += ["-v", f"{host_path}:{container_path}" + ("" if host_path == "/tmp" else ":z")]
            for key, value in _CONTAINER_ENV.items():
                cmd += ["-e", f"{key}={value}"]
            for key, value in _resource_labels().items():  # lets cleanup find an interrupted run
                cmd += ["--label", f"{key}={value}"]
            return cmd + [self.cluster.podman_image]
        return [podman_bin, "exec", "-i", f"{self.pid}", f"{toolname}"]

    def _find_cmd(self, command_name):
        return self.get_tool(command_name)

    def get_sstables(self, *args, **kwargs):
        files = super(ScyllaPodmanNode, self).get_sstables(*args, **kwargs)
        prefix = self.get_path()
        return [
            "/usr/lib/scylla" + f[len(prefix):] if f.startswith(prefix) else f
            for f in files
        ]

    def get_env(self):
        return os.environ.copy()

    def copy_config_files(self):
        pass

    def import_config_files(self):
        self.update_yaml()

    def kill(self, __signal):
        if self.pid is None:
            return
        self._signal_service(self._scylla_service_name(), str(int(__signal)))
        self._last_status_check = 0.0  # don't let a cached UP hide the kill

    def pause(self):
        """Pause the Scylla process inside the container using SIGSTOP.

        Overrides the base Node.pause() because self.pid is a container ID
        string — not an OS-level integer PID — so os.kill() / psutil.Process()
        would crash with TypeError.
        """
        if self.pid is None:
            return
        self._signal_service(self._scylla_service_name(), "STOP", warn_prefix=f"Cannot pause {self.name}")

    def resume(self):
        """Resume the Scylla process inside the container using SIGCONT.

        Overrides the base Node.resume() for the same reason as pause().
        """
        if self.pid is None:
            return
        self._signal_service(self._scylla_service_name(), "CONT", warn_prefix=f"Cannot resume {self.name}")

    def unlink(self, file_path):
        if not os.path.exists(file_path):
            return
        # Mount the parent directory (not the file itself) because a bind-
        # mounted file IS the mount point — ``rm`` inside the container would
        # fail with EBUSY if we mounted the file directly.
        parent_dir = os.path.dirname(os.path.abspath(file_path))
        try:
            self.get_container_client().run_container(
                image=BUSYBOX_IMAGE,
                name=f"ccm-unlink-{uuid.uuid4().hex[:12]}",
                volumes={parent_dir: parent_dir},
                command=["rm", os.path.abspath(file_path)],
                detach=False,
                remove=True,
            )
        except ContainerClientError as exc:
            LOGGER.warning("unlink %s via busybox failed: %s", file_path, exc)

    def chmod(self, file_path, permissions):
        prefix = self.get_path()
        if file_path.startswith(prefix):
            path_inside = self.base_data_path + file_path[len(prefix):]
        else:
            path_inside = file_path
        _busybox_chmod(file_path, path_inside, permissions, f"chmod {permissions} for {self.name}")

    def rmtree(self, path):
        _busybox_chmod(self.get_path(), "/node", "777", f"rmtree chmod for {self.name}")
        super(ScyllaPodmanNode, self).rmtree(path)
