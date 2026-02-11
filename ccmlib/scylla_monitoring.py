"""Manages a scylla-monitoring stack for a CCM cluster."""

import fcntl
import glob
import hashlib
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import urllib.request
import urllib.error

from ccmlib import common
from ccmlib.common import logger
from ccmlib.container_client import ContainerRuntimeNotFoundError, get_container_client

SCYLLA_MONITORING_REPO = 'https://github.com/scylladb/scylla-monitoring.git'
# Pinned scylla-monitoring commit (master as of 2026-10); image versions
# come from its versions.sh.
SCYLLA_MONITORING_COMMIT = '5a7eb141b6127e62d9e4d259d1d171566e8e963b'
# versions.sh of the pinned commit, for when there is no checkout to read.
_PINNED_IMAGE_VERSIONS = {
    'PROMETHEUS_VERSION': 'v3.14.0',
    'GRAFANA_VERSION': '13.2.2',
    'ALERT_MANAGER_VERSION': 'v0.34.1',
}
# Listen address of the stack; set to 0.0.0.0 to expose it on all interfaces.
BIND_ADDRESS_ENV = 'CCM_MONITORING_BIND_ADDRESS'
# Anonymous Grafana role (Viewer by default); e.g. Admin or Editor to edit dashboards.
GRAFANA_ANON_ROLE_ENV = 'CCM_MONITORING_GRAFANA_ANON_ROLE'

# Podman's default network: Prometheus publishes its port here and joins the cluster networks too.
_PROMETHEUS_NETWORK = 'podman'

# Datasource UID used in built-in (fallback) dashboards.
_DATASOURCE_UID = 'ccm-prometheus'

def _default_monitoring_dir():
    """Dot-named: ~/.ccm subdirectories are cluster names."""
    return os.path.join(common.get_default_path(), '.scylla-monitoring')


# ---------------------------------------------------------------------------
# Port availability
# ---------------------------------------------------------------------------

def _bracket(host):
    """IPv6 literals need brackets in host:port strings and URLs."""
    return f'[{host}]' if ':' in host else host


def _is_port_available(port, host='127.0.0.1'):
    """Check whether *port* on *host* is free to bind."""
    family = socket.AF_INET6 if ':' in host else socket.AF_INET
    try:
        with socket.socket(family, socket.SOCK_STREAM) as s:
            # Like the Go servers that will bind it: lingering TIME_WAIT
            # sockets from a previous stack must not count as "in use".
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((host, port))
            return True
    except OSError:
        return False


# Ports Scylla nodes (and node_exporter) listen on; a stack port there would clash with them.
_SCYLLA_HOST_PORTS = {7000, 7001, 7199, 9042, 9100, 9142, 9180, 10000, 19042, 19142}


def _find_available_port(start_port, max_attempts=100, exclude=(), host='127.0.0.1'):
    """First free port from *start_port* on, skipping *exclude* (siblings' picks); RuntimeError if none."""
    end = min(start_port + max_attempts, 65536)  # bind() raises OverflowError past 65535
    for port in range(start_port, end):
        if port not in exclude and (port == start_port or port not in _SCYLLA_HOST_PORTS) \
                and _is_port_available(port, host):
            return port
    raise RuntimeError(
        f"Could not find a free port in {start_port}-{end - 1}")


# ---------------------------------------------------------------------------
# scylla-monitoring repo & dashboard generation
# ---------------------------------------------------------------------------

# Written after a successful checkout: only a marked clone is used.
_CLONE_MARKER = '.ccm-clone-complete'


def _clone_complete(path):
    return os.path.isfile(os.path.join(path, _CLONE_MARKER))


def _clone_monitoring_repo(target_dir):
    """Shallow-fetch scylla-monitoring at the pinned commit.  Returns *True* on success."""
    steps = [
        ['git', 'init', '-q', target_dir],
        ['git', '-C', target_dir, 'fetch', '-q', '--depth', '1',
         SCYLLA_MONITORING_REPO, SCYLLA_MONITORING_COMMIT],
        ['git', '-C', target_dir, 'checkout', '-q', 'FETCH_HEAD'],
    ]
    try:
        for cmd in steps:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
            if result.returncode != 0:
                logger.warning(
                    f"{' '.join(cmd[:4])} failed "
                    f"(exit {result.returncode}): {result.stderr.strip()}")
                return False
        return True
    except FileNotFoundError:
        logger.warning("git is not installed; cannot clone scylla-monitoring")
    except subprocess.TimeoutExpired:
        logger.warning("git clone scylla-monitoring timed out")
    except Exception as e:
        logger.warning(f"Failed to clone scylla-monitoring: {e}")
    return False


_DS_OBJ = {"type": "prometheus", "uid": _DATASOURCE_UID}


def _fix_dashboard_datasources(dashboard):
    """Rewrite prometheus datasource refs to our UID object: provisioned dashboards
    don't resolve string refs reliably in modern Grafana."""
    if isinstance(dashboard, dict):
        for key in list(dashboard.keys()):
            val = dashboard[key]
            if key == 'datasource':
                if val == 'prometheus':
                    dashboard[key] = dict(_DS_OBJ)
                elif isinstance(val, dict) and val.get('type') == 'prometheus':
                    val['uid'] = _DATASOURCE_UID
                elif isinstance(val, dict) and val.get('name') == 'prometheus':
                    # Schema v2 (DataQuery) refs by "name", which Grafana uses as the uid.
                    val['name'] = _DATASOURCE_UID
                # null, "grafana", other types → leave alone
            else:
                _fix_dashboard_datasources(val)
    elif isinstance(dashboard, list):
        for item in dashboard:
            _fix_dashboard_datasources(item)


def _postprocess_dashboards(output_dir):
    """Fix datasource references in all generated dashboard JSON files."""
    for fname in os.listdir(output_dir):
        if not fname.endswith('.json'):
            continue
        fpath = os.path.join(output_dir, fname)
        try:
            with open(fpath, 'r') as f:
                dashboard = json.load(f)
            _fix_dashboard_datasources(dashboard)
            with open(fpath, 'w') as f:
                json.dump(dashboard, f, indent=2)
                f.write('\n')
        except Exception as e:
            logger.warning(f"Failed to post-process dashboard {fname}: {e}")


def _dashboard_templates(monitoring_dir):
    try:
        return sorted(f for f in os.listdir(os.path.join(monitoring_dir, 'grafana'))
                      if f.endswith('.template.json'))
    except OSError:
        return []


def _dashboard_inputs_mtime(monitoring_dir):
    """Newest mtime of what make_dashboards.py reads: catches checkouts and uncommitted edits."""
    grafana = os.path.join(monitoring_dir, 'grafana')
    paths = [os.path.join(monitoring_dir, 'make_dashboards.py'), os.path.join(grafana, 'types.json')]
    paths += [os.path.join(grafana, f) for f in _dashboard_templates(monitoring_dir)]
    return max((os.path.getmtime(p) for p in paths if os.path.exists(p)), default=0)


def _dashboard_version(cluster):
    """Return ``major.minor`` of the cluster's Scylla version, else ``master``."""
    if getattr(cluster, 'docker_image', None):
        return 'master'  # container clusters report a placeholder version ('3.0')
    try:
        m = re.match(r'(\d+\.\d+)', str(cluster.version()))
    except Exception:
        m = None
    return m.group(1) if m else 'master'


def _generate_dashboards(monitoring_dir, output_dir, scylla_version='master'):
    """Run the checkout's make_dashboards.py for *scylla_version* (e.g. 2026.1 or master);
    returns how many dashboards were generated."""
    make_dashboards = os.path.join(monitoring_dir, 'make_dashboards.py')
    types_file = os.path.join(monitoring_dir, 'grafana', 'types.json')
    templates_dir = os.path.join(monitoring_dir, 'grafana')

    if not os.path.isfile(make_dashboards) or not os.path.isfile(types_file):
        logger.warning(
            f"scylla-monitoring checkout at {monitoring_dir} is missing "
            f"make_dashboards.py or grafana/types.json")
        return 0

    os.makedirs(output_dir, exist_ok=True)
    generated = 0

    for fname in _dashboard_templates(monitoring_dir):
        template_path = os.path.join(templates_dir, fname)
        try:
            cmd = [
                sys.executable, make_dashboards,
                '-t', types_file,
                '-d', template_path,
                '-af', output_dir,
                # Left literal, Grafana rejects the dashboard (as generate-dashboards.sh sets them).
                '-R', '__REFRESH_INTERVAL__=5m',
                '-R', '__MONITOR_VERSION__=master',
                '-R', '__MONITOR_BRANCH_VERSION=master',
                # make_dashboards.py derives __SCYLLA_VERSION_DASHED__ from this one.
                '-R', f'__SCYLLA_VERSION_DOT__={scylla_version}',
                '-V', scylla_version,
            ]
            result = subprocess.run(
                cmd, capture_output=True, text=True, timeout=30)
            if result.returncode == 0:
                generated += 1
            else:
                logger.warning(
                    f"make_dashboards.py failed for {fname}: "
                    f"{result.stderr.strip()}")
        except Exception as e:
            logger.warning(f"make_dashboards.py failed for {fname}: {e}")

    if generated:
        _postprocess_dashboards(output_dir)

    return generated


# ---------------------------------------------------------------------------
# Fallback: minimal built-in overview dashboard
# ---------------------------------------------------------------------------

def _make_panel(title, expr, legend, unit, grid_pos, datasource, y_max=None):
    """Build a Grafana timeseries panel definition."""
    panel = {
        "type": "timeseries",
        "title": title,
        "gridPos": {"x": grid_pos[0], "y": grid_pos[1],
                     "w": grid_pos[2], "h": grid_pos[3]},
        "targets": [{
            "expr": expr,
            "legendFormat": legend,
            "datasource": datasource,
        }],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "custom": {
                    "drawStyle": "line",
                    "fillOpacity": 10,
                    "lineWidth": 1,
                    "showPoints": "never",
                },
            },
            "overrides": [],
        },
        "options": {
            "tooltip": {"mode": "multi"},
            "legend": {"displayMode": "table", "placement": "bottom"},
        },
    }
    if y_max is not None:
        panel["fieldConfig"]["defaults"]["max"] = y_max
    return panel


def _scylla_overview_dashboard():
    """Return a minimal built-in Scylla Overview dashboard (fallback)."""
    ds = {"type": "prometheus", "uid": _DATASOURCE_UID}
    return {
        "id": None,
        "uid": "scylla-overview-ccm",
        "title": "Scylla Overview",
        "tags": ["scylla", "ccm"],
        "editable": True,
        "graphTooltip": 1,
        "schemaVersion": 39,
        "version": 1,
        "time": {"from": "now-1h", "to": "now"},
        "refresh": "30s",
        "panels": [
            _make_panel(
                title="CPU Utilization",
                expr="avg by (instance) (scylla_reactor_utilization)",
                legend="{{instance}}",
                unit="percentunit", y_max=1,
                grid_pos=(0, 0, 12, 8), datasource=ds,
            ),
            _make_panel(
                title="CQL Requests / sec",
                expr="sum by (instance) (rate(scylla_transport_requests_served[1m]))",
                legend="{{instance}}",
                unit="ops",
                grid_pos=(12, 0, 12, 8), datasource=ds,
            ),
            _make_panel(
                title="Memory Free",
                expr="sum by (instance) (scylla_memory_free_memory)",
                legend="{{instance}}",
                unit="bytes",
                grid_pos=(0, 8, 12, 8), datasource=ds,
            ),
            _make_panel(
                title="Active CQL Connections",
                expr="sum by (instance) (scylla_transport_current_connections)",
                legend="{{instance}}",
                unit="short",
                grid_pos=(12, 8, 12, 8), datasource=ds,
            ),
            _make_panel(
                title="Total Reads / sec",
                expr="sum by (instance) (rate(scylla_cql_reads[1m]))",
                legend="{{instance}}",
                unit="ops",
                grid_pos=(0, 16, 12, 8), datasource=ds,
            ),
            _make_panel(
                title="Total Writes / sec",
                expr='sum by (instance) (rate({__name__=~"scylla_cql_(inserts|updates|deletes)"}[1m]))',
                legend="{{instance}}",
                unit="ops",
                grid_pos=(12, 16, 12, 8), datasource=ds,
            ),
        ],
    }


_BUILTIN_DASHBOARDS = {
    'scylla-overview.json': _scylla_overview_dashboard,
}


# ---------------------------------------------------------------------------
# Resolve monitoring directory
# ---------------------------------------------------------------------------

def _resolve_monitoring_dir(monitoring_dir=None, cluster_dir=None):
    """First existing checkout of: argument, $SCYLLA_MONITORING_DIR, <cluster_dir>/scylla-monitoring,
    the default clone; None if none (start() then clones)."""
    # Absolute: a relative path in a -v mount is taken as a named volume.
    if monitoring_dir and os.path.isdir(monitoring_dir):
        return os.path.abspath(monitoring_dir)

    env_dir = os.environ.get('SCYLLA_MONITORING_DIR')
    if env_dir and os.path.isdir(env_dir):
        return os.path.abspath(env_dir)

    if cluster_dir:
        cluster_local = os.path.join(cluster_dir, 'scylla-monitoring')
        if os.path.isdir(cluster_local):
            return os.path.abspath(cluster_local)

    default_dir = _default_monitoring_dir()
    if _clone_complete(default_dir):
        return default_dir

    return None


# ---------------------------------------------------------------------------
# MonitoringStack
# ---------------------------------------------------------------------------

class MonitoringStack:
    """Prometheus, Grafana and Alertmanager containers for one cluster; per-cluster ports
    let several stacks run side by side."""

    # Set by ScyllaCluster after a failed automatic start; a successful start() clears it.
    START_FAILED_MARKER = '.start-failed'

    def __init__(self, cluster, monitoring_dir=None, grafana_port=3000,
                 prometheus_port=9090, alertmanager_port=9093,
                 start_alertmanager=True, bind_address=None):
        self.cluster = cluster
        self.bind_address = bind_address or os.environ.get(BIND_ADDRESS_ENV) or '127.0.0.1'
        self.monitoring_dir = _resolve_monitoring_dir(monitoring_dir, cluster_dir=cluster.get_path())
        self.grafana_port = grafana_port
        self.prometheus_port = prometheus_port
        self.alertmanager_port = alertmanager_port
        # Ad-hoc clusters that only want dashboards can skip Alertmanager.
        self.start_alertmanager = start_alertmanager
        self._working_dir = os.path.abspath(os.path.join(cluster.get_path(), 'monitoring'))
        self._home_dashboard_filename = None

    @staticmethod
    def default_ports(cluster_id=0):
        """Compute default ports offset by cluster ID to avoid conflicts."""
        ports = {
            'grafana_port': 3000 + cluster_id * 10,
            'prometheus_port': 9090 + cluster_id * 10,
            'alertmanager_port': 9093 + cluster_id * 10,
        }
        for k, p in ports.items():
            # Bumps stay below the next id's +10 and miss the +3 sibling (hits end in 0).
            while p in _SCYLLA_HOST_PORTS:
                p += 1
            ports[k] = p
        return ports

    def _image(self, repo, var):
        """Image *repo* tagged with the version *var* pinned in versions.sh."""
        try:
            with open(os.path.join(self.monitoring_dir, 'versions.sh')) as f:
                m = re.search(rf'^{var}=["\']?([^"\'\s]+)', f.read(), re.M)
        except (OSError, TypeError):  # no checkout (built-in dashboards)
            m = None
        return f'docker.io/{repo}:{m.group(1) if m else _PINNED_IMAGE_VERSIONS[var]}'

    def _runtime(self):
        """Container runtime of the owning cluster (podman clusters), else the host's."""
        if getattr(self.cluster, 'is_podman', lambda: False)() is True:
            return 'podman'
        # The runtime that started the stack: another shell may pick a different one
        # (CCM_CONTAINER_RUNTIME), where an empty inventory would look like a clean stop.
        persisted = getattr(self.cluster, 'monitoring_runtime', None)
        if isinstance(persisted, str) and persisted:
            return persisted
        get_client = getattr(self.cluster, 'get_container_client', None)
        if get_client is None:
            # Relocatable clusters own no client: detect like ccm does, so podman-only hosts work.
            if getattr(self, '_host_runtime', None) is None:
                try:
                    self._host_runtime = get_container_client().runtime_name
                except ContainerRuntimeNotFoundError:
                    self._host_runtime = 'docker'  # the run itself then reports it missing
            return self._host_runtime
        name = get_client().runtime_name
        return name if isinstance(name, str) else 'docker'

    def _is_podman(self):
        if getattr(self, '_is_podman_cached', None) is not None:
            return self._is_podman_cached
        rt = self._runtime()
        if rt == 'podman':
            result = True
        else:
            try:
                out = subprocess.run([rt, '--version'], capture_output=True, text=True, timeout=30).stdout
                result = 'podman' in out.lower()
            except (OSError, subprocess.SubprocessError):
                result = False
        self._is_podman_cached = result
        return result

    def _is_rootless_docker(self):
        try:
            out = subprocess.run([self._runtime(), 'info', '--format', '{{.SecurityOptions}}'],
                                 capture_output=True, text=True, timeout=30).stdout
        except (OSError, subprocess.SubprocessError):
            return False
        return 'rootless' in out

    def _user_args(self):
        """Run as the host user, so it can write and later delete the mounted data dirs."""
        if self._is_podman():
            # keep-id maps the host uid to itself; rootful podman has no user namespace to map.
            keep_id = ['--userns=keep-id'] if os.geteuid() != 0 else []
            return keep_id + ['--user', f'{os.getuid()}:{os.getgid()}']
        if self._is_rootless_docker():
            return ['--user', '0:0']  # container root is the host user; any other uid is a subuid
        return ['--user', f'{os.getuid()}:{os.getgid()}']

    def _dial_host(self):
        """Address clients use to reach the stack: the bind address, or loopback
        when bound to all interfaces (not "localhost", which may resolve to ::1)."""
        return '127.0.0.1' if self.bind_address in ('0.0.0.0', '::') else _bracket(self.bind_address)

    def _container_name(self, service):
        """Return the Docker container name for a service."""
        # Hash the canonical path: same-named clusters in different ccm dirs must not collide,
        # while a symlinked path to the same cluster must still find its stack.
        path_hash = hashlib.sha1(os.path.realpath(self.cluster.get_path()).encode()).hexdigest()[:8]
        return f'ccm-{self.cluster.name}-{path_hash}-{service}'

    def _cluster_networks(self):
        """Podman networks the nodes live on: rootless podman can't reach them from the host."""
        topology = getattr(self.cluster, 'network_topology', None)
        rack_networks = getattr(topology, 'rack_networks', None)
        if isinstance(rack_networks, dict):
            networks = [info['network_name'] for info in rack_networks.values()]
        else:
            network = getattr(self.cluster, 'cluster_network', None)
            networks = [network] if isinstance(network, str) and network else []
        return networks if networks and self._is_podman() else []

    def _static_ip(self, network):
        """Prometheus IP on a rack network, just below the gateway: a dynamic one could
        take the static IP of a node whose container doesn't exist yet."""
        topology = getattr(self.cluster, 'network_topology', None)
        for info in (getattr(topology, 'rack_networks', None) or {}).values():
            if info['network_name'] == network and info.get('gateway'):
                ip = str(ipaddress.ip_address(info['gateway']) - 1)
                # Racks created before .253 was reserved may have a node there.
                return None if ip in {n.address() for n in self.cluster.nodelist()} else ip
        return None

    def _prometheus_networks(self):
        """Networks the running Prometheus container is attached to (empty if it doesn't
        exist, None if inspect failed)."""
        try:
            result = subprocess.run(
                [self._runtime(), 'inspect', '--format', '{{json .NetworkSettings.Networks}}',
                 self._container_name('prometheus')],
                capture_output=True, text=True, timeout=30)
            if result.returncode == 0:
                return set(json.loads(result.stdout or '{}') or {})
            return set() if 'no such' in result.stderr.lower() else None
        except (OSError, subprocess.SubprocessError, ValueError):
            return None

    def _connect_cluster_networks(self):
        """Attach Prometheus to cluster networks added after it started (e.g. a new rack)."""
        attached = self._prometheus_networks()
        if attached is None:
            # Unknown is not absent: a new rack's nodes would silently go unscraped.
            raise RuntimeError(f"Could not inspect {self._container_name('prometheus')} networks")
        if _PROMETHEUS_NETWORK not in attached:
            return  # not created yet (initial start), or a --net=host stack
        failed = [n for n in self._cluster_networks() if n not in attached and not self._network_cmd('connect', n)]
        if failed:
            # Else the new rack's nodes silently go unscraped.
            raise RuntimeError(f"Failed to attach {self._container_name('prometheus')} to {failed}")

    def detach_cluster_networks(self):
        """Disconnect a kept Prometheus from cluster networks about to be removed."""
        # Forced network removal would delete a still-attached Prometheus: callers must not proceed.
        attached = self._prometheus_networks()
        if attached is None:
            raise RuntimeError(f"Could not inspect {self._container_name('prometheus')} networks")
        for network in self._cluster_networks():
            if network in attached:
                self._network_cmd('disconnect', network)
        left = self._prometheus_networks()
        left = set(self._cluster_networks()) if left is None else left & set(self._cluster_networks())
        if left:
            raise RuntimeError(f"Failed to detach {self._container_name('prometheus')} from {sorted(left)}")

    def _network_cmd(self, action, network):
        name = self._container_name('prometheus')
        try:
            ip = self._static_ip(network) if action == 'connect' else None
            result = subprocess.run([self._runtime(), 'network', action] + (['--ip', ip] if ip else [])
                                    + [network, name], capture_output=True, text=True, timeout=30)
        except (OSError, subprocess.SubprocessError) as e:
            logger.warning(f"Failed to {action} {name} network {network}: {e}")
            return False
        if result.returncode != 0:
            logger.warning(f"Failed to {action} {name} network {network}: {result.stderr.strip()}")
        return result.returncode == 0

    # ------------------------------------------------------------------
    # Port resolution
    # ------------------------------------------------------------------

    def _resolve_ports(self):
        """Move busy ports to the next free one, on the cluster too so the choice is persisted."""
        resolved = {}
        for attr in ('grafana_port', 'prometheus_port', 'alertmanager_port'):
            requested = getattr(self, attr)
            actual = _find_available_port(requested, exclude=set(resolved.values()), host=self.bind_address)
            if actual != requested:
                logger.info(
                    f"Port {requested} in use, using {actual} for "
                    f"{attr.replace('_port', '')}")
            resolved[attr] = actual
        # Apply and persist only once every port resolved, so a failure
        # leaves the saved config untouched.
        changed = False
        for attr, actual in resolved.items():
            changed |= actual != getattr(self.cluster, attr, actual)
            setattr(self, attr, actual)
            if hasattr(self.cluster, attr):
                setattr(self.cluster, attr, actual)
        if changed:
            self.cluster._update_config()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self):
        """Start the containers and block until healthy; busy ports move to the next
        free one, persisted in the cluster config. A no-op if the stack is already running."""
        os.makedirs(self._working_dir, exist_ok=True)
        # Concurrent starters (CLI, node starts) would otherwise remove each other's fresh containers.
        with open(os.path.join(self._working_dir, '.start.lock'), 'w') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if self.is_running():
                return  # started by another process while we waited
            self._start()

    def _start(self):
        # Remove our own stale containers first so their ports don't look taken.
        self._stop_containers()
        # Slow, port-independent work (clone, dashboards, image pulls) stays outside the global lock.
        self._prepare_start()
        # Global lock (taken after the per-cluster one) until the stack answers: --net=host Grafana
        # binds asynchronously, so a concurrent cluster could otherwise pick and probe the same port.
        with open(os.path.join(common.get_default_path(), '.monitoring-ports.lock'), 'w') as ports_lock:
            fcntl.flock(ports_lock, fcntl.LOCK_EX)
            self._start_containers()
            # Not rolled back on timeout: a slow (e.g. loaded host) stack still comes up.
            self._wait_until_ready(timeout=60)
        try:
            os.unlink(os.path.join(self._working_dir, self.START_FAILED_MARKER))
        except FileNotFoundError:
            pass
        logger.info(
            f"Monitoring started: Grafana {self.grafana_url()}, "
            f"Prometheus {self.prometheus_url()}"
        )

    def _prepare_start(self):
        # Ensure we have a scylla-monitoring checkout for dashboards
        if not self.monitoring_dir:
            self._ensure_monitoring_repo()
        self._write_grafana_provisioning()
        images = [self._image('prom/prometheus', 'PROMETHEUS_VERSION'), self._image('grafana/grafana', 'GRAFANA_VERSION')]
        if self.start_alertmanager:
            images.append(self._image('prom/alertmanager', 'ALERT_MANAGER_VERSION'))
        for image in images:
            try:
                if subprocess.run([self._runtime(), 'image', 'inspect', image],
                                  capture_output=True, timeout=30).returncode != 0:
                    subprocess.run([self._runtime(), 'pull', image], capture_output=True, timeout=600)
            except (OSError, subprocess.SubprocessError) as e:
                logger.debug("Could not pre-pull %s: %s", image, e)  # `run` pulls (and reports) it

    def _start_containers(self):
        self._resolve_ports()
        # Later processes reconnect with this, else is_running() expects a missing Alertmanager.
        # Same for the bind address: the env var may be unset in the reconnecting shell.
        # And the runtime, so reconnect and teardown use the one that owns the containers.
        runtime = self._runtime()
        if (getattr(self.cluster, 'monitoring_alertmanager', True) != self.start_alertmanager or
                getattr(self.cluster, 'monitoring_bind_address', None) != self.bind_address or
                getattr(self.cluster, 'monitoring_runtime', None) != runtime):
            self.cluster.monitoring_alertmanager = self.start_alertmanager
            self.cluster.monitoring_bind_address = self.bind_address
            self.cluster.monitoring_runtime = runtime
            self.cluster._update_config()

        # Containers run as the host uid (--user), so default permissions suffice.
        targets_dir = os.path.join(self._working_dir, 'prometheus', 'targets')
        data_dir = os.path.join(self._working_dir, 'data', 'prometheus_data')
        os.makedirs(targets_dir, exist_ok=True)
        os.makedirs(data_dir, exist_ok=True)

        # Generate and write initial targets
        self.update_targets()

        # Generate prometheus.yml
        self._write_prometheus_config()

        # The Prometheus port may have moved since _prepare_start() wrote the provisioning.
        self._write_grafana_datasource()

        try:
            self._start_prometheus(targets_dir, data_dir)
            self._start_grafana()
            if self.start_alertmanager:
                self._start_alertmanager()
        except BaseException:
            self._stop_containers()  # don't leave a half-started stack running
            raise

    def stop(self):
        """Stop all monitoring stack containers."""
        logger.info(f"Stopping monitoring stack for cluster {self.cluster.name}")
        os.makedirs(self._working_dir, exist_ok=True)
        # Same lock as start(), so a concurrent stop can't tear down a half-started stack.
        with open(os.path.join(self._working_dir, '.start.lock'), 'w') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self._stop_containers()
        # A failed `rm -f` (e.g. daemon down) must not look like a clean stop to callers.
        result = subprocess.run([self._runtime(), 'ps', '-a', '--format', '{{.Names}}'],
                                capture_output=True, text=True, timeout=30)
        names = {self._container_name(svc) for svc in ('prometheus', 'grafana', 'alertmanager')}
        if result.returncode != 0 or names & set(result.stdout.split()):
            raise RuntimeError(f"Could not confirm removal of monitoring containers for {self.cluster.name}")

    # ------------------------------------------------------------------
    # Repo / dashboard generation
    # ------------------------------------------------------------------

    def _ensure_monitoring_repo(self):
        """Clone scylla-monitoring to the default location if not present."""
        default_dir = _default_monitoring_dir()
        parent = os.path.dirname(default_dir)
        os.makedirs(parent, exist_ok=True)
        # The clone is shared by every ccm process: one clones, the others wait and reuse it.
        with open(default_dir + '.lock', 'w') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not _clone_complete(default_dir):
                logger.info(
                    f"Cloning scylla-monitoring to {default_dir} "
                    f"(one-time setup for dashboards)...")
                for stale in glob.glob(os.path.join(parent, '.scylla-monitoring-clone-*')):
                    shutil.rmtree(stale, ignore_errors=True)  # a killed clone; we hold the lock
                tmp_dir = tempfile.mkdtemp(dir=parent, prefix='.scylla-monitoring-clone-')
                if not _clone_monitoring_repo(tmp_dir):
                    shutil.rmtree(tmp_dir, ignore_errors=True)
                    logger.warning(
                        "Could not clone scylla-monitoring; "
                        "using built-in fallback dashboard")
                    return
                open(os.path.join(tmp_dir, _CLONE_MARKER), 'w').close()
                if os.path.isdir(default_dir) and not os.listdir(default_dir):
                    os.rmdir(default_dir)
                elif os.path.isdir(default_dir):
                    # Unmarked: not a clone of ours, so never delete it.
                    aside = f'{default_dir}.bak-{int(time.time())}'
                    os.rename(default_dir, aside)
                    logger.warning(f"Moved unrecognized {default_dir} aside to {aside}")
                os.rename(tmp_dir, default_dir)
        self.monitoring_dir = default_dir

    # ------------------------------------------------------------------
    # Config generation
    # ------------------------------------------------------------------

    def _write_prometheus_config(self):
        """Write a minimal prometheus.yml configuration."""
        config_dir = os.path.join(self._working_dir, 'prometheus')
        os.makedirs(config_dir, exist_ok=True)
        config_file = os.path.join(config_dir, 'prometheus.yml')

        content = (
            "global:\n"
            "  scrape_interval: 20s\n"
            "  evaluation_interval: 20s\n"
            "\n"
            "scrape_configs:\n"
            "  - job_name: 'scylla'\n"
            "    file_sd_configs:\n"
            "      - files:\n"
            "          - '/etc/prometheus/targets/scylla_servers.yml'\n"
            "        refresh_interval: 10s\n"
        )
        # The generated dashboards query recording rules (e.g. wlatencyp99).
        if self._rules_dir():
            content += "\nrule_files:\n  - /etc/prometheus/prom_rules/*.yml\n"
        if self.start_alertmanager:
            # In podman-network mode Alertmanager shares Prometheus's netns.
            host = '127.0.0.1' if self._cluster_networks() else self._dial_host()
            content += ("\nalerting:\n  alertmanagers:\n    - static_configs:\n"
                        f"        - targets: ['{host}:{self.alertmanager_port}']\n")

        with open(config_file, 'w') as f:
            f.write(content)

    def _write_grafana_provisioning(self):
        """Datasource and dashboards; the built-in overview is the fallback when the real
        dashboards can't be generated (no checkout, no pyyaml)."""
        self._write_grafana_datasource()

        # --- dashboards ---
        dashboards_dir = os.path.join(self._working_dir, 'grafana', 'dashboards')
        os.makedirs(dashboards_dir, exist_ok=True)
        # Generation runs make_dashboards.py ~20 times: reuse the output while its inputs match.
        stamp_file = os.path.join(dashboards_dir, '.ccm-stamp')
        stamp = json.dumps([self.monitoring_dir, _dashboard_inputs_mtime(self.monitoring_dir),
                            str(_dashboard_version(self.cluster)), os.path.getmtime(__file__)]) \
            if self.monitoring_dir else None
        existing = [f for f in os.listdir(dashboards_dir) if f.endswith('.json')]
        try:
            with open(stamp_file) as f:
                reuse = bool(stamp and existing) and f.read() == stamp
        except OSError:
            reuse = False

        generated = len(existing) if reuse else 0
        if not reuse:
            # File names carry the Scylla version; stale ones would duplicate dashboards.
            for fname in existing + ['.ccm-stamp']:
                if os.path.exists(os.path.join(dashboards_dir, fname)):
                    os.unlink(os.path.join(dashboards_dir, fname))

            # 1. Generate from scylla-monitoring templates (the real dashboards)
            if self.monitoring_dir:
                generated = _generate_dashboards(
                    self.monitoring_dir, dashboards_dir, _dashboard_version(self.cluster))
                if generated:
                    logger.info(
                        f"Generated {generated} dashboards from scylla-monitoring")
                # A partial run must be retried next start, not reused.
                if generated and generated == len(_dashboard_templates(self.monitoring_dir)):
                    with open(stamp_file, 'w') as f:
                        f.write(stamp)

        # 2. Fallback: write minimal built-in dashboards
        if not generated:
            logger.info("Using built-in fallback dashboards")
            self._write_builtin_dashboards(dashboards_dir)

        # Land on Overview instead of Grafana's empty default Home page.
        for fname in sorted(os.listdir(dashboards_dir)):
            if fname.startswith('scylla-overview') and fname.endswith('.json'):
                self._home_dashboard_filename = fname
                break

        # --- dashboard provisioning config ---
        prov_dashboards_dir = os.path.join(
            self._working_dir, 'grafana', 'provisioning', 'dashboards')
        os.makedirs(prov_dashboards_dir, exist_ok=True)

        dashboard_config = os.path.join(prov_dashboards_dir, 'dashboards.yml')
        config_content = (
            "apiVersion: 1\n"
            "providers:\n"
            "  - name: 'scylla'\n"
            "    type: file\n"
            "    allowUiUpdates: true\n"
            "    options:\n"
            "      path: /var/lib/grafana/dashboards\n"
        )
        with open(dashboard_config, 'w') as f:
            f.write(config_content)

    def _write_grafana_datasource(self):
        datasources_dir = os.path.join(
            self._working_dir, 'grafana', 'provisioning', 'datasources')
        os.makedirs(datasources_dir, exist_ok=True)

        datasource_file = os.path.join(datasources_dir, 'prometheus.yml')
        content = (
            "apiVersion: 1\n"
            "datasources:\n"
            "  - name: prometheus\n"
            f"    uid: {_DATASOURCE_UID}\n"
            "    type: prometheus\n"
            "    access: proxy\n"
            f"    url: http://{self._dial_host()}:{self.prometheus_port}\n"
            "    isDefault: true\n"
        )
        with open(datasource_file, 'w') as f:
            f.write(content)

    def _write_builtin_dashboards(self, dest_dir):
        """Write built-in Scylla dashboard JSON files to *dest_dir*."""
        for filename, dashboard_fn in _BUILTIN_DASHBOARDS.items():
            filepath = os.path.join(dest_dir, filename)
            with open(filepath, 'w') as f:
                json.dump(dashboard_fn(), f, indent=2)
                f.write('\n')

    # ------------------------------------------------------------------
    # Container management
    # ------------------------------------------------------------------

    def _rules_dir(self):
        """scylla-monitoring's recording rules dir, if there is a checkout."""
        if not self.monitoring_dir:
            return None
        rules_dir = os.path.join(self.monitoring_dir, 'prometheus', 'prom_rules')
        return rules_dir if os.path.isdir(rules_dir) else None

    def _start_prometheus(self, targets_dir, data_dir):
        """Start the Prometheus container."""
        name = self._container_name('prometheus')
        prometheus_config = os.path.join(
            self._working_dir, 'prometheus', 'prometheus.yml')

        cmd = [
            self._runtime(), 'run', '-d',
            '--name', name,
        ]
        networks = self._cluster_networks()
        if networks:
            # Node IPs live on podman networks, unreachable from the host when rootless.
            bind = _bracket(self.bind_address)
            cmd.extend(['--network', _PROMETHEUS_NETWORK,
                        '-p', f'{bind}:{self.prometheus_port}:{self.prometheus_port}'])
            if self.start_alertmanager:
                # Alertmanager joins this netns (see _start_alertmanager), so publish its port here.
                cmd.extend(['-p', f'{bind}:{self.alertmanager_port}:{self.alertmanager_port}'])
            for network in networks:
                ip = self._static_ip(network)
                cmd.extend(['--network', f'{network}:ip={ip}' if ip else network])
            listen_address = f'0.0.0.0:{self.prometheus_port}'
        else:
            cmd.append('--net=host')
            listen_address = f'{_bracket(self.bind_address)}:{self.prometheus_port}'
        cmd.extend(self._user_args())
        cmd.extend([
            '-v', f'{prometheus_config}:/etc/prometheus/prometheus.yml:z',
            '-v', f'{targets_dir}:/etc/prometheus/targets:z',
            '-v', f'{data_dir}:/prometheus:z',
        ])
        if self._rules_dir():
            cmd.extend(['-v', f'{self._rules_dir()}:/etc/prometheus/prom_rules:ro,z'])
        cmd.extend([
            self._image('prom/prometheus', 'PROMETHEUS_VERSION'),
            f'--web.listen-address={listen_address}',
            '--config.file=/etc/prometheus/prometheus.yml',
            '--storage.tsdb.path=/prometheus',
        ])

        logger.info(f"Starting Prometheus: {' '.join(cmd)}")
        try:
            result = subprocess.run(
                cmd, capture_output=True, text=True, timeout=600)  # includes first image pull
            if result.returncode != 0:
                raise RuntimeError(
                    f"Failed to start Prometheus container (exit {result.returncode}):\n"
                    f"stdout: {result.stdout}\nstderr: {result.stderr}")
        except subprocess.TimeoutExpired:
            raise RuntimeError("Docker run for Prometheus timed out")

    def _start_grafana(self):
        """Start the Grafana container."""
        name = self._container_name('grafana')
        provisioning_dir = os.path.join(
            self._working_dir, 'grafana', 'provisioning')
        dashboards_dir = os.path.join(
            self._working_dir, 'grafana', 'dashboards')

        cmd = [
            self._runtime(), 'run', '-d',
            '--name', name,
            '--net=host',
        ]
        # Host uid so Grafana can write the mounted plugins dir; else its bundled-plugin
        # update fails and leaves prometheus unregistered (as scylla-monitoring does).
        cmd.extend(self._user_args())
        cmd.extend([
            '-e', f'GF_SERVER_HTTP_ADDR={self.bind_address}',
            '-e', f'GF_SERVER_HTTP_PORT={self.grafana_port}',
            '-e', 'GF_AUTH_ANONYMOUS_ENABLED=true',
            # Else the default admin/admin login bypasses the anonymous role below.
            '-e', 'GF_AUTH_DISABLE_LOGIN_FORM=true',
            '-e', 'GF_AUTH_BASIC_ENABLED=false',
            # Loopback is still shared by every local user, so more than Viewer is opt-in.
            '-e', f"GF_AUTH_ANONYMOUS_ORG_ROLE={os.environ.get(GRAFANA_ANON_ROLE_ENV) or 'Viewer'}",
            '-v', f'{provisioning_dir}:/etc/grafana/provisioning:z',
            '-v', f'{dashboards_dir}:/var/lib/grafana/dashboards:z',
        ])
        if self._home_dashboard_filename:
            cmd.extend([
                '-e',
                'GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH='
                f'/var/lib/grafana/dashboards/{self._home_dashboard_filename}',
            ])

        # Mount scylla plugin if available
        if self.monitoring_dir:
            plugins_dir = os.path.join(self.monitoring_dir, 'grafana', 'plugins')
            if os.path.isdir(plugins_dir):
                cmd.extend([
                    '-v', f'{plugins_dir}:/var/lib/grafana/plugins:z',
                    '-e', 'GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=scylladb-scylla-datasource',
                ])

        cmd.append(self._image('grafana/grafana', 'GRAFANA_VERSION'))

        logger.info(f"Starting Grafana: {' '.join(cmd)}")
        try:
            result = subprocess.run(
                cmd, capture_output=True, text=True, timeout=600)  # includes first image pull
            if result.returncode != 0:
                raise RuntimeError(
                    f"Failed to start Grafana container (exit {result.returncode}):\n"
                    f"stdout: {result.stdout}\nstderr: {result.stderr}")
        except subprocess.TimeoutExpired:
            raise RuntimeError("Docker run for Grafana timed out")

    def _write_alertmanager_config(self):
        """Write a minimal alertmanager.yml configuration."""
        config_dir = os.path.join(self._working_dir, 'alertmanager')
        os.makedirs(config_dir, exist_ok=True)
        config_file = os.path.join(config_dir, 'alertmanager.yml')

        content = (
            "route:\n"
            "  receiver: 'default'\n"
            "receivers:\n"
            "  - name: 'default'\n"
        )

        with open(config_file, 'w') as f:
            f.write(content)

    def _start_alertmanager(self):
        """Start the Alertmanager container."""
        self._write_alertmanager_config()
        name = self._container_name('alertmanager')
        alertmanager_config = os.path.join(
            self._working_dir, 'alertmanager', 'alertmanager.yml')

        if self._cluster_networks():
            # A bridged Prometheus can't reach the host's loopback; share its netns instead.
            net, listen = f'--network=container:{self._container_name("prometheus")}', '0.0.0.0'
        else:
            net, listen = '--net=host', _bracket(self.bind_address)
        cmd = [
            self._runtime(), 'run', '-d',
            '--name', name,
            net,
        ]
        cmd.extend([
            '-v', f'{alertmanager_config}:/etc/alertmanager/alertmanager.yml:z',
            self._image('prom/alertmanager', 'ALERT_MANAGER_VERSION'),
            f'--web.listen-address={listen}:{self.alertmanager_port}',
            # clustering port would otherwise listen on all interfaces
            '--cluster.listen-address=',
            '--config.file=/etc/alertmanager/alertmanager.yml',
        ])

        logger.info(f"Starting Alertmanager: {' '.join(cmd)}")
        try:
            result = subprocess.run(
                cmd, capture_output=True, text=True, timeout=600)  # includes first image pull
            if result.returncode != 0:
                raise RuntimeError(
                    f"Failed to start Alertmanager container (exit {result.returncode}):\n"
                    f"stdout: {result.stdout}\nstderr: {result.stderr}")
        except subprocess.TimeoutExpired:
            raise RuntimeError("Docker run for Alertmanager timed out")

    def _stop_containers(self):
        """Stop and remove all monitoring containers for this cluster."""
        # Alertmanager first: it may share Prometheus's netns, which blocks removing Prometheus.
        for service in ('alertmanager', 'grafana', 'prometheus'):
            name = self._container_name(service)
            try:
                subprocess.run(
                    [self._runtime(), 'stop', name],
                    capture_output=True, timeout=30)
            except Exception as e:
                logger.debug("Failed to stop container %s: %s", name, e)
            try:
                subprocess.run(
                    [self._runtime(), 'rm', '-f', name],
                    capture_output=True, timeout=10)
            except Exception as e:
                logger.debug("Failed to remove container %s: %s", name, e)

    # ------------------------------------------------------------------
    # Health / status
    # ------------------------------------------------------------------

    def is_running(self):
        """Check whether all of our own containers are running (not an HTTP
        probe: another service may own the port), so a half-started stack is restarted."""
        services = ['prometheus', 'grafana'] + (['alertmanager'] if self.start_alertmanager else [])
        running = self._running_containers() or set()
        return all(self._container_name(svc) in running for svc in services)

    def has_containers(self):
        """True if any of our containers exists, e.g. a half-started or exited stack that must be torn down."""
        existing = self._running_containers(include_stopped=True)
        if existing is None:
            return True  # unknown: assume they do, so their mounted dirs are not deleted
        return any(self._container_name(svc) in existing
                   for svc in ('prometheus', 'grafana', 'alertmanager'))

    def rename_containers(self, suffix):
        """Rename our existing containers to <name>-<suffix>; return the resulting names."""
        existing = self._running_containers(include_stopped=True)
        if existing is None:
            raise RuntimeError(f"Could not list monitoring containers of {self.cluster.name}")
        renamed = []  # (old, new)
        for svc in ('prometheus', 'grafana', 'alertmanager'):
            name = self._container_name(svc)
            if name not in existing:
                continue
            new_name = f'{name}-{suffix}'
            try:
                self._rename(name, new_name)
                renamed.append((name, new_name))
            except (OSError, subprocess.SubprocessError) as e:
                # Under its old name a later same-named cluster would remove it; abort so removal can be retried,
                # undoing earlier renames so that retry still finds (and reports) them.
                stranded = []
                for old, new in reversed(renamed):
                    try:
                        self._rename(new, old)
                    except (OSError, subprocess.SubprocessError):
                        stranded.append(new)
                hint = f"; remove manually: {' '.join(stranded)}" if stranded else ''
                raise RuntimeError(f"Failed to rename kept container {name}: {e}{hint}") from e
        return [new for _, new in renamed]

    def _rename(self, name, new_name):
        subprocess.run([self._runtime(), 'rename', name, new_name],
                       capture_output=True, text=True, timeout=30, check=True)

    def _running_containers(self, include_stopped=False):
        """Container names, or None if `ps` failed (state unknown)."""
        try:
            result = subprocess.run(
                [self._runtime(), 'ps'] + (['-a'] if include_stopped else []) + ['--format', '{{.Names}}'],
                capture_output=True, text=True, timeout=30)
        except Exception:
            return None
        return set(result.stdout.split()) if result.returncode == 0 else None

    def update_targets(self):
        """Regenerate scylla_servers.yml from current cluster state."""
        os.makedirs(self._working_dir, exist_ok=True)
        # Serialize concurrent writers; as with cluster.conf, the last writer's topology wins.
        with open(os.path.join(self._working_dir, '.targets.lock'), 'w') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self._write_targets_file(self._generate_targets_yaml())
        if self._cluster_networks():
            self._connect_cluster_networks()

    def _generate_targets_yaml(self):
        """Per-DC scylla_servers.yml entries. Any running, non-decommissioned node counts,
        whatever its gossip state: it is scrapable before it joins the ring."""
        from ccmlib.node import Status
        dc_targets = {}
        for node in self.cluster.nodelist():
            if node.status == Status.DECOMMISSIONED or not node.is_running():
                continue
            dc = node.data_center or "datacenter1"
            # Node options win over cluster ones, as in ScyllaNode's scylla.yaml generation.
            options = {**self.cluster._config_options, **node.get_config_options()}
            port = options.get('prometheus_port')
            if port == 0:  # metrics disabled on this node
                continue
            port = port or 9180
            dc_targets.setdefault(dc, []).append(f'{_bracket(node.address())}:{port}')

        return [
            {"targets": targets, "labels": {"cluster": self.cluster.name, "dc": dc}}
            for dc, targets in dc_targets.items()
        ]

    def _write_targets_file(self, targets):
        """Atomic write targets to the file that Prometheus watches."""
        targets_dir = os.path.join(self._working_dir, 'prometheus', 'targets')
        os.makedirs(targets_dir, exist_ok=True)

        targets_file = os.path.join(targets_dir, 'scylla_servers.yml')

        # Atomic rename so Prometheus never reads a partial file; mkstemp's 0600 is widened to the usual 0644.
        fd, tmp_path = tempfile.mkstemp(
            dir=targets_dir, prefix='.scylla_servers_', suffix='.yml.tmp'
        )
        try:
            with os.fdopen(fd, 'w') as f:
                json.dump(targets, f, indent=2)
                f.write('\n')
            os.chmod(tmp_path, 0o644)
            os.replace(tmp_path, targets_file)
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass  # Best-effort cleanup of temp file
            raise

    def _wait_until_ready(self, timeout=60):
        """Block until Prometheus and Grafana report healthy; TimeoutError otherwise."""
        deadline = time.time() + timeout

        # Wait for Prometheus
        while time.time() < deadline:
            try:
                url = f"http://{self._dial_host()}:{self.prometheus_port}/-/ready"
                req = urllib.request.Request(url, method='GET')
                with urllib.request.urlopen(req, timeout=2) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                logger.debug("Prometheus not ready yet at port %s", self.prometheus_port)
            time.sleep(1)
        else:
            raise TimeoutError(
                f"Prometheus not ready at {self._dial_host()}:{self.prometheus_port} "
                f"after {timeout}s"
            )

        # Wait for Grafana
        while time.time() < deadline:
            try:
                url = f"http://{self._dial_host()}:{self.grafana_port}/api/health"
                req = urllib.request.Request(url, method='GET')
                with urllib.request.urlopen(req, timeout=2) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                logger.debug("Grafana not ready yet at port %s", self.grafana_port)
            time.sleep(1)
        else:
            raise TimeoutError(
                f"Grafana not ready at {self._dial_host()}:{self.grafana_port} "
                f"after {timeout}s"
            )

    # ------------------------------------------------------------------
    # Convenience accessors
    # ------------------------------------------------------------------

    def grafana_address(self):
        """Return (host, port) tuple for Grafana."""
        return (self._dial_host(), self.grafana_port)

    def prometheus_address(self):
        """Return (host, port) tuple for Prometheus."""
        return (self._dial_host(), self.prometheus_port)

    def grafana_url(self):
        host, port = self.grafana_address()
        return f"http://{host}:{port}"

    def prometheus_url(self):
        host, port = self.prometheus_address()
        return f"http://{host}:{port}"
