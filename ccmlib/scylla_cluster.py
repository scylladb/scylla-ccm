# ccm clusters
import glob
import logging
import os
import shutil
import sys
import time
import subprocess
import signal
import tempfile
import warnings
from typing import List, Tuple
import uuid
import datetime

import psutil
from ruamel.yaml import YAML

from ccmlib import common
from ccmlib.cluster import Cluster
from ccmlib.scylla_node import ScyllaNode
from ccmlib.node import NodeError
from ccmlib import scylla_repository
from ccmlib.scylla_monitoring import MonitoringStack
from ccmlib.utils.version import ComparableScyllaVersion

# After a failed automatic monitoring start, node starts wait this long before retrying.
MONITORING_RETRY_SECONDS = 600

SNITCH = 'org.apache.cassandra.locator.GossipingPropertyFileSnitch'
MANAGER_DB_NAME = 'manager-db'


class ScyllaCluster(Cluster):

    def __init__(self, path, name, partitioner=None, install_dir=None,
                 create_directory=True, version=None, verbose=False,
                 force_wait_for_cluster_start=False, manager=None, skip_manager_server=False,
                 manager_own_db=False, manager_db_install_dir=None, **kwargs):
        install_func = common.scylla_extract_install_dir_and_mode

        cassandra_version = kwargs.get('cassandra_version', version)
        docker_image = kwargs.get('docker_image')

        self._loaded_install_dir = None
        if cassandra_version:
            self.scylla_reloc = True
            # loading an existing release cluster: reuse the install_dir from cluster.conf instead of
            # re-resolving the version (S3 listing) on every ccm command, see #771.
            # unstable/hotfix versions still go through setup(), which re-downloads them when their package hash changes
            if not create_directory and cassandra_version.startswith('release:'):
                self._loaded_install_dir = install_dir
            # If install_dir is provided (e.g., when loading from disk), extract the mode from it
            # Otherwise, it will be set later in load_from_repository
            if install_dir:
                _, self.scylla_mode = install_func(install_dir)
            else:
                self.scylla_mode = None
        elif docker_image:
            self.scylla_reloc = False
            self.scylla_mode = None
        else:
            self.scylla_reloc = False
            install_dir, self.scylla_mode = install_func(install_dir)

        self.started = False
        self.force_wait_for_cluster_start = force_wait_for_cluster_start
        self._scylla_manager = None
        self.skip_manager_server = skip_manager_server
        self.manager_own_db = manager_own_db
        # Must be a Scylla source tree dir (release mode) or its build/<mode> dir, not a relocatable package dir.
        self.manager_db_install_dir = os.path.abspath(manager_db_install_dir) if manager_db_install_dir else None
        self.scylla_version = cassandra_version

        super(ScyllaCluster, self).__init__(path, name, partitioner,
                                            install_dir, create_directory,
                                            version, verbose,
                                            snitch=SNITCH, cassandra_version=cassandra_version,
                                            docker_image=docker_image)

        # Set timeouts after parent init, as scylla_mode may be set in load_from_repository
        self.__set_default_timeouts()
        self.debug(f"ScyllaCluster: cassandra_version={cassandra_version} docker_image={docker_image} install_dir={install_dir} scylla_mode={self.scylla_mode} default_wait_other_notice_timeout={self.default_wait_other_notice_timeout} default_wait_for_binary_proto={self.default_wait_for_binary_proto}")

        # The manager's helper DB cluster must never get a manager of its own. A user cluster with
        # this name can't be told apart from the helper here, so it silently gets none.
        if name == MANAGER_DB_NAME:
            return

        if not manager:
            scylla_ext_opts = os.getenv('SCYLLA_EXT_OPTS', "").split()
            opts_i = 0
            while opts_i < len(scylla_ext_opts):
                if scylla_ext_opts[opts_i].startswith("--scylla-manager="):
                   manager = scylla_ext_opts[opts_i].split('=')[1]
                opts_i += 1

        if manager:
            self._scylla_manager = ScyllaManager(self, manager)

        if os.path.exists(os.path.join(self.get_path(), common.SCYLLAMANAGER_DIR)):
            self._scylla_manager = ScyllaManager(self)

    def load_from_repository(self, version, verbose):
        install_dir = self._loaded_install_dir
        if install_dir:
            try:
                common.validate_install_dir(install_dir)
                version = common.get_scylla_version(install_dir)
            except (common.CCMError, OSError):
                install_dir = None  # damaged or deleted install, let setup() repair it
        if not install_dir:
            install_dir, version = scylla_repository.setup(version, verbose)
            if self._loaded_install_dir and install_dir != self._loaded_install_dir:
                # the repair may resolve a newer patch dir, save it so later commands don't repeat the repair
                filename = os.path.join(self.get_path(), 'cluster.conf')
                with open(filename, 'r') as f:
                    data = YAML().load(f)
                data['install_dir'] = install_dir
                # write a unique 0600 temp file and replace, so an interrupted or concurrent write leaves cluster.conf intact
                fd, tmp = tempfile.mkstemp(dir=self.get_path(), prefix='cluster.conf.')
                with os.fdopen(fd, 'w') as f:
                    YAML().dump(data, f)
                os.chmod(tmp, os.stat(filename).st_mode)
                os.replace(tmp, filename)
        install_dir, self.scylla_mode = common.scylla_extract_install_dir_and_mode(install_dir)
        assert self.scylla_mode is not None
        self.__set_default_timeouts()
        self.debug(f"ScyllaCluster: load_from_repository: install_dir={install_dir} scylla_mode={self.scylla_mode} default_wait_other_notice_timeout={self.default_wait_other_notice_timeout} default_wait_for_binary_proto={self.default_wait_for_binary_proto}")
        return install_dir, version

    def __set_default_timeouts(self):
        self.default_wait_other_notice_timeout = 120 if self.scylla_mode != 'debug' else 600
        self.default_wait_for_binary_proto = 420 if self.scylla_mode != 'debug' else 900

    # override get_node_jmx_port for scylla-jmx
    # scylla-jmx listens on the unique node address (127.0.<cluster.id><node.id>)
    # so there's no need to listen on a different port for every jmx instance
    def get_node_jmx_port(self, nodeid):
        return 7199

    def create_node(self, name, auto_bootstrap,
                    storage_interface, jmx_port, remote_debug_port,
                    initial_token, save=True, binary_interface=None, thrift_interface=None):
        if thrift_interface is not None:
            warnings.warn("thrift_interface is deprecated and will be removed in a future version", DeprecationWarning, stacklevel=2)
        return ScyllaNode(name, self, auto_bootstrap,
                          storage_interface, jmx_port, remote_debug_port,
                          initial_token, save, binary_interface, scylla_manager=self._scylla_manager)

    # copy from cluster
    def __update_pids(self, started):
        for node, p, _ in started:
            node._update_pid(p)

    def start_nodes(self, nodes=None, no_wait=False, verbose=False, wait_for_binary_proto=None,
              wait_other_notice=None, wait_normal_token_owner=None, jvm_args=None, profile_options=None,
              quiet_start=False):
        if wait_for_binary_proto is None:
            wait_for_binary_proto = self.force_wait_for_cluster_start
        if wait_other_notice is None:
            wait_other_notice = self.force_wait_for_cluster_start
        if wait_normal_token_owner is None and wait_other_notice:
            wait_normal_token_owner = True
        self.debug(f"start_nodes: no_wait={no_wait} wait_for_binary_proto={wait_for_binary_proto} wait_other_notice={wait_other_notice} wait_normal_token_owner={wait_normal_token_owner} force_wait_for_cluster_start={self.force_wait_for_cluster_start}")
        self.started=True

        p = None
        if jvm_args is None:
            jvm_args = []

        marks = []
        if wait_other_notice:
            marks = [(node, node.mark_log()) for node in list(self.nodes.values()) if node.is_running()]

        if nodes is None:
            nodes = list(self.nodes.values())
        elif isinstance(nodes, ScyllaNode):
            nodes = [nodes]

        started: List[Tuple[ScyllaNode, subprocess.Popen, int]]  = []
        for node in nodes:
            if not node.is_running():
                if started:
                    last_node, _, last_mark = started[-1]
                    last_node.watch_log_for("node is now in normal status|Starting listening for CQL clients",
                                            verbose=verbose, from_mark=last_mark,
                                            process=last_node._process_scylla)
                mark = 0
                if os.path.exists(node.logfilename()):
                    mark = node.mark_log()

                p = node.start(update_pid=False, jvm_args=jvm_args,
                               profile_options=profile_options, no_wait=no_wait,
                               wait_for_binary_proto=wait_for_binary_proto,
                               wait_other_notice=wait_other_notice,
                               wait_normal_token_owner=False)
                started.append((node, p, mark))
                marks.append((node, mark))

        self.__update_pids(started)

        for node, p, _ in started:
            if not node.is_running():
                raise NodeError(f"Error starting {node.name}.", p)

        if wait_for_binary_proto:
            for node, _, mark in started:
                node.watch_log_for("Starting listening for CQL clients",
                                   verbose=verbose, from_mark=mark)

        if wait_other_notice:
            for old_node, mark in marks:
                for node, _, _ in started:
                    if old_node is not node:
                        old_node.watch_log_for_alive(node, from_mark=mark, timeout=self.default_wait_other_notice_timeout)
                        old_node.watch_rest_for_alive(node, timeout=self.default_wait_other_notice_timeout,
                                                      wait_normal_token_owner=wait_normal_token_owner)

        return started

    def _reconnect_monitoring_stack(self):
        """Each ccm invocation is a new process: re-attach containers a previous one left,
        so stop()/remove() can tear them down."""
        if self.monitoring_stack and self.monitoring_stack.is_running():
            return  # already connected
        if not os.path.isdir(os.path.join(self.get_path(), 'monitoring')):
            # start() creates this dir before any container and they all bind-mount from it:
            # without it there is nothing to adopt, so no runtime is needed (e.g. to remove()).
            return
        stack = MonitoringStack(
            self,
            monitoring_dir=self.monitoring_dir,
            grafana_port=self.grafana_port,
            prometheus_port=self.prometheus_port,
            alertmanager_port=self.alertmanager_port,
            start_alertmanager=self.monitoring_alertmanager,
            bind_address=getattr(self, 'monitoring_bind_address', None),
        )
        if stack.has_containers():  # also a half-started stack, so stop() can clean it up
            self.monitoring_stack = stack

    def _stop_monitoring(self):
        if not os.path.isdir(os.path.join(self.get_path(), 'monitoring')):
            return  # never started: no containers to stop
        self._reconnect_monitoring_stack()
        if self.monitoring_stack and self.monitoring_stack.has_containers():
            try:
                self.monitoring_stack.stop()
            except Exception as e:
                print(f"Warning: Failed to stop monitoring stack: {e}", file=sys.stderr)

    def _detach_kept_monitoring(self):
        """A kept Prometheus must leave the cluster networks before they are removed
        (`network rm -f` would remove it too)."""
        self._reconnect_monitoring_stack()
        if self.monitoring_stack:
            self.monitoring_stack.detach_cluster_networks()

    def _ensure_monitoring_started(self, retry_failed=True):
        """Start an enabled stack (blocking); failures only warn so they never block the cluster.
        Skipped while start() is starting nodes: it calls this once afterwards."""
        if not self.monitoring_enabled or getattr(self, '_notify_suspended', False):
            return
        monitoring_dir = os.path.join(self.get_path(), 'monitoring')
        failed_marker = os.path.join(monitoring_dir, MonitoringStack.START_FAILED_MARKER)
        # A failed start is slow (image pulls, timeouts): node starts (any process) skip retries for a while.
        if not retry_failed and os.path.exists(failed_marker) and \
                time.time() - os.path.getmtime(failed_marker) < MONITORING_RETRY_SECONDS:
            return
        self._reconnect_monitoring_stack()
        if self.monitoring_stack and self.monitoring_stack.is_running():
            return
        try:
            self.monitoring_stack = MonitoringStack(
                self,
                monitoring_dir=self.monitoring_dir,
                grafana_port=self.grafana_port,
                prometheus_port=self.prometheus_port,
                alertmanager_port=self.alertmanager_port,
                start_alertmanager=self.monitoring_alertmanager,
            )
            # Locks against concurrent `ccm nodeX start`s and skips a stack started meanwhile.
            self.monitoring_stack.start()  # blocks until ready; clears the marker
        except Exception as e:
            os.makedirs(monitoring_dir, exist_ok=True)
            open(failed_marker, 'w').close()
            print(f"Warning: Failed to start monitoring stack: {e}", file=sys.stderr)

    # override cluster
    def start(self, no_wait=False, verbose=False, wait_for_binary_proto=None,
              wait_other_notice=None, jvm_args=None, profile_options=None,
              quiet_start=False):
        kwargs = dict(**locals())
        del kwargs['self']
        # Per-node target syncs are O(N^2); sync once after all nodes are up.
        self._notify_suspended = True
        started = None
        try:
            started = self.start_nodes(**kwargs)
            if self._scylla_manager and not self.skip_manager_server:
                self._scylla_manager.start()
        finally:
            self._notify_suspended = False
            # Nodes that did start get synced even on failure; a monitoring error must not
            # replace the node-start exception. Starting the stack blocks, so not for no_wait/failures.
            try:
                if not no_wait and started is not None:
                    self._ensure_monitoring_started()
                self._notify_topology_change()  # also reconnects to a stack started elsewhere
                if no_wait and self.monitoring_enabled and not (self.monitoring_stack and self.monitoring_stack.is_running()):
                    self.warning("Monitoring not started with --no-wait; run 'ccm monitoring start' or a blocking start")
            except Exception as e:
                self.warning(f"Failed to update monitoring: {e}")

        return started

    def stop_nodes(self, nodes=None, wait=True, gently=True, wait_other_notice=False, other_nodes=None, wait_seconds=None):
        if nodes is None:
            nodes = list(self.nodes.values())
        elif isinstance(nodes, ScyllaNode):
            nodes = [nodes]

        marks = []
        if wait_other_notice:
            if not other_nodes:
                other_nodes = [node for node in list(self.nodes.values()) if node not in nodes]
            marks = [(node, node.mark_log()) for node in other_nodes if node.is_live()]

        # stop all nodes in parallel
        for node in nodes:
            node.do_stop(gently=gently)

        # wait for stopped nodes is needed
        if wait or wait_other_notice:
            for node in nodes:
                node.wait_until_stopped(wait_seconds, marks, dump_core=gently)

        return [node for node in nodes if not node.is_running()]

    def stop(self, wait=True, gently=True, wait_other_notice=False, other_nodes=None, wait_seconds=None, keep_monitoring=False):
        # Reconnect to monitoring containers left by a previous process,
        # then stop them before nodes go down (unless asked to keep them).
        if not keep_monitoring:
            self._stop_monitoring()

        kwargs = dict(**locals())
        del kwargs['self']
        del kwargs['keep_monitoring']
        errors = []
        if self._scylla_manager and not self.skip_manager_server:
            # A failing manager/DB stop must not leave the nodes running.
            for stop in (self._scylla_manager.stop, self._scylla_manager.stop_db):
                try:
                    stop(gently)
                except Exception as e:
                    errors.append(e)
        # The stack is already down (or kept); per-node syncs would be pointless.
        self._notify_suspended = True
        try:
            stopped = self.stop_nodes(**kwargs)
        finally:
            self._notify_suspended = False
        for e in errors[1:]:
            logging.error("additional failure while stopping scylla-manager: %r", e)
        if errors:
            raise errors[0]
        return stopped

    def clear(self):
        super().clear()
        # Manager state (clusters, tasks) lives in the helper DB, so it goes too.
        db = self._scylla_manager.db_cluster if self._scylla_manager else None
        if db is not None:
            db.clear()

    def get_scylla_mode(self):
        return self.scylla_mode

    def is_scylla_reloc(self):
        return self.scylla_reloc

    def enable_ssl(self, ssl_path, require_client_auth):
        """
        Enables SSL encryption for client connections to the cluster.

        Copies the required SSL certificate and key files from the specified path to the cluster directory,
        and updates the cluster configuration to enable client encryption.

        Parameters:
            ssl_path (str): Path to the directory containing SSL files ('ccm_node.pem', 'ccm_node.key', and optionally 'ccm_node.cer').
            require_client_auth (bool): If True, enables client authentication and copies the truststore file.

        Side Effects:
            - Copies SSL files into the cluster directory.
            - Updates the 'client_encryption_options' in the cluster configuration.
        """
        # Validate required SSL files exist before copying
        for required_file in ['ccm_node.pem', 'ccm_node.key']:
            file_path = os.path.join(ssl_path, required_file)
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"Required SSL file not found: {file_path}")
        shutil.copyfile(os.path.join(ssl_path, 'ccm_node.pem'), os.path.join(self.get_path(), 'ccm_node.pem'))
        shutil.copyfile(os.path.join(ssl_path, 'ccm_node.key'), os.path.join(self.get_path(), 'ccm_node.key'))
        ssl_options = {
            'enabled': True,
            'certificate': os.path.join(self.get_path(), "ccm_node.pem"),
            'keyfile': os.path.join(self.get_path(), "ccm_node.key")
        }

        if require_client_auth:
            cer_src = os.path.join(ssl_path, 'ccm_node.cer')
            cer_dst = os.path.join(self.get_path(), "ccm_node.cer")
            if not os.path.exists(cer_src):
                raise FileNotFoundError(f"Required client certificate file not found: {cer_src}")
            shutil.copyfile(cer_src, cer_dst)
            truststore_ssl_options = {'require_client_auth': require_client_auth,
                                       'truststore': cer_dst
                                       }
            ssl_options.update(truststore_ssl_options)

        self._config_options['client_encryption_options'] = ssl_options
        self._update_config()

    def enable_internode_ssl(self, node_ssl_path, internode_encryption='all'):
        # Validate required SSL files exist before copying
        for required_file in ['trust.pem', 'ccm_node.pem', 'ccm_node.key']:
            file_path = os.path.join(node_ssl_path, required_file)
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"Required SSL file not found: {file_path}")
        shutil.copyfile(os.path.join(node_ssl_path, 'trust.pem'), os.path.join(self.get_path(), 'internode-trust.pem'))
        shutil.copyfile(os.path.join(node_ssl_path, 'ccm_node.pem'), os.path.join(self.get_path(), 'internode-ccm_node.pem'))
        shutil.copyfile(os.path.join(node_ssl_path, 'ccm_node.key'), os.path.join(self.get_path(), 'internode-ccm_node.key'))
        node_ssl_options = {
            'internode_encryption': internode_encryption,
            'certificate': os.path.join(self.get_path(), 'internode-ccm_node.pem'),
            'keyfile': os.path.join(self.get_path(), 'internode-ccm_node.key'),
            'truststore': os.path.join(self.get_path(), 'internode-trust.pem'),
        }

        self._config_options['server_encryption_options'] = node_ssl_options
        self._update_config()

    def _update_config(self, install_dir=None):
        """
        add scylla specific item to the cluster.conf
        :return: None
        """
        super(ScyllaCluster, self)._update_config()

        filename = os.path.join(self.get_path(), 'cluster.conf')

        with open(filename, 'r') as f:
            data = YAML().load(f)

        if self.is_scylla_reloc():
            data['scylla_version'] = self.scylla_version

        # Save scylla_mode so that nodes added via `ccm add` use the same build mode
        if self.scylla_mode:
            data['scylla_mode'] = self.scylla_mode

        if self._scylla_manager and self._scylla_manager.install_dir:
            data['scylla_manager_install_path'] = self._scylla_manager.install_dir

        if self.manager_own_db:
            data['manager_own_db'] = True
        if self.manager_db_install_dir:
            data['manager_db_install_dir'] = self.manager_db_install_dir

        with open(filename, 'w') as f:
            YAML().dump(data, f)

    def sctool(self, cmd):
        if self._scylla_manager is None:
            raise Exception("scylla manager not enabled - sctool command cannot be executed")
        return self._scylla_manager.sctool(cmd)

    def start_scylla_manager(self):
        if not self._scylla_manager or self.skip_manager_server:
            return
        self._scylla_manager.start()

    def stop_scylla_manager(self, gently=True):
        if not self._scylla_manager or self.skip_manager_server:
            return
        self._scylla_manager.stop(gently)

    def upgrade_cluster(self, upgrade_version):
        """
        Support when uses relocatable packages only
        :param upgrade_version: relocatables name. Example: unstable/master:2020-11-18T08:57:53Z
        """
        for node in self.nodelist():
            node.upgrade(upgrade_version)

        self._update_config(install_dir=self.nodelist()[0].node_install_dir)

    def repair(self):
        """
        Repairs the whole cluster, both vnode (with nodetool repair) and tablet (with nodetool cluster repair) keyspaces
        """
        self.nodetool("repair")

        stdout, _ = self.nodelist()[0].nodetool('help')
        if "  cluster  " in stdout:
            for node in list(self.nodes.values()):
                if node.is_running():
                    node.nodetool("cluster repair")
                    break


class ScyllaManager:
    def __init__(self, scylla_cluster, install_dir=None):
        self.scylla_cluster = scylla_cluster
        self._process_scylla_manager = None
        self._pid = None
        self.auth_token = str(uuid.uuid4())
        self.install_dir = install_dir
        # Manager's DB hosts; None means node 1 of the managed cluster (the historical default).
        self.db_hosts = None
        self._db_cluster = None
        if install_dir:
            if not os.path.exists(self._get_path()):
                os.mkdir(self._get_path())
            self._install(install_dir)
        else:
            self._update_pid()

    @property
    def version(self):
        stdout, _ = self.sctool(["version"], ignore_exit_status=True)
        version_string = stdout[stdout.find(": ") + 2:].strip()  # Removing unnecessary information
        version_code = ComparableScyllaVersion(version_string)
        return version_code

    def _install(self, install_dir):
        self._copy_config_files(install_dir)
        self._copy_bin_files(install_dir)
        self._update_config(install_dir)

    def _get_api_address(self):
        return f"{self.scylla_cluster.get_node_ip(1)}:5080"

    def _update_config(self, install_dir=None):
        conf_file = os.path.join(self._get_path(), common.SCYLLAMANAGER_CONF)
        with open(conf_file, 'r') as f:
            data = YAML().load(f)
        data['http'] = self._get_api_address()
        if 'database' not in data:
            data['database'] = {}
        data['database']['hosts'] = self.db_hosts or [self.scylla_cluster.get_node_ip(1)]
        data['database']['replication_factor'] = min(3, len(self.db_hosts)) if self.db_hosts else 3
        if install_dir and self.version < ComparableScyllaVersion("2.5"):
            data['database']['migrate_dir'] = os.path.join(install_dir, 'schema', 'cql')
        if 'https' in data:
            del data['https']
        if 'tls_cert_file' in data:
            del data['tls_cert_file']
        if 'tls_key_file' in data:
            del data['tls_key_file']
        if 'logger' not in data:
            data['logger'] = {}
        data['logger']['mode'] = 'stderr'
        if 'repair' not in data:
            data['repair'] = {}
        if self.version < ComparableScyllaVersion("2.2"):
            data['repair']['segments_per_repair'] = 16
        data['prometheus'] = f"{self.scylla_cluster.get_node_ip(1)}:56091"
        # Changing port to 56091 since the manager and the first node share the same ip and 56090 is already in use
        # by the first node's manager agent
        data["debug"] = f"{self.scylla_cluster.get_node_ip(1)}:5611"
        # Since both the manager server and the first node use the same address, the manager can't use port
        # 56112, as node 1's agent already seized it
        if 'ssh' in data:
            del data['ssh']
        keys_to_delete = []
        for key in data:
            if not data[key]:
                keys_to_delete.append(key)  # can't delete from dict during loop
        for key in keys_to_delete:
            del data[key]
        with open(conf_file, 'w') as f:
            YAML().dump(data, f)

    def _copy_config_files(self, install_dir):
        conf_dir = os.path.join(install_dir, 'etc')
        if not os.path.exists(conf_dir):
            raise Exception(f"{install_dir} is not a valid scylla-manager install dir")
        for name in os.listdir(conf_dir):
            filename = os.path.join(conf_dir, name)
            if os.path.isfile(filename):
                shutil.copy(filename, self._get_path())

    def _copy_bin_files(self, install_dir):
        os.mkdir(os.path.join(self._get_path(), 'bin'))
        files = ['sctool', 'scylla-manager', 'scylla-manager-agent']
        for name in files:
            src = os.path.join(install_dir, name)
            if not os.path.exists(src):
                raise Exception(f"{src} not found in scylla-manager install dir")
            shutil.copy(src, os.path.join(self._get_path(), 'bin', name))

    @property
    def is_agent_available(self):
        return os.path.exists(os.path.join(self._get_path(), 'bin', 'scylla-manager-agent'))

    def _get_path(self):
        return os.path.join(self.scylla_cluster.get_path(), common.SCYLLAMANAGER_DIR)

    def _get_pid_file(self):
        return os.path.join(self._get_path(), "scylla-manager.pid")

    def _update_pid(self):
        if not os.path.isfile(self._get_pid_file()):
            return

        start = time.time()
        pidfile = self._get_pid_file()
        while not (os.path.isfile(pidfile) and os.stat(pidfile).st_size > 0):
            if time.time() - start > 30.0:
                print("Timed out waiting for pidfile {} to be filled (current time is {}): File {} size={}".format(
                        pidfile,
                        datetime.now(),
                        'exists' if os.path.isfile(pidfile) else 'does not exist' if not os.path.exists(pidfile) else 'is not a file',
                        os.stat(pidfile).st_size if os.path.exists(pidfile) else -1))
                break
            else:
                time.sleep(0.1)

        try:
            with open(self._get_pid_file(), 'r') as f:
                self._pid = int(f.readline().strip())
        except IOError as e:
            raise NodeError(f'Problem starting scylla-manager due to {e}')

    def _get_db_cluster(self, create):
        """Return the manager's own DB cluster, loading it from disk or (if create) building it."""
        if self._db_cluster is not None:
            return self._db_cluster
        from ccmlib.cluster_factory import ClusterFactory
        cluster = self.scylla_cluster
        db_path = os.path.join(cluster.get_path(), MANAGER_DB_NAME)
        if os.path.exists(os.path.join(db_path, 'cluster.conf')):
            db = ClusterFactory.load(cluster.get_path(), MANAGER_DB_NAME)
        elif create:
            install_dir = self._db_install_dir(cluster)
            try:
                # A dir without cluster.conf is a leftover that would break populate().
                shutil.rmtree(db_path, ignore_errors=True)
                db = self._create_db_cluster(cluster, install_dir)
            except BaseException:
                # A half-created dir would make the next start load a cluster without nodes.
                shutil.rmtree(db_path, ignore_errors=True)
                raise
        else:
            return None
        if not cluster.manager_db_install_dir:
            # With an override the helper derives mode and timeouts from its own install dir.
            db.scylla_mode = cluster.scylla_mode
            db.default_wait_for_binary_proto = cluster.default_wait_for_binary_proto
        for node in db.nodelist():
            node.set_smp(1)
        self._db_cluster = db
        return db

    @staticmethod
    def _db_install_dir(cluster):
        install_dir = cluster.get_install_dir()
        if install_dir is None:
            raise NodeError("manager_own_db is not supported for docker clusters")
        if cluster.manager_db_install_dir:
            return cluster.manager_db_install_dir
        if not cluster.is_scylla_reloc():
            # get_install_dir() is the source root; the mode comes from the build/<mode> path.
            install_dir = os.path.join(install_dir, 'build', cluster.scylla_mode)
        return install_dir

    def _create_db_cluster(self, cluster, install_dir):
        db = ScyllaCluster(cluster.get_path(), MANAGER_DB_NAME, install_dir=install_dir)
        if cluster.is_scylla_reloc() and not cluster.manager_db_install_dir:
            # Reuse the resolved package dir: passing the version would re-run the network setup.
            db.scylla_reloc = True
            db.scylla_version = cluster.scylla_version
        # TODO(scylladb/scylladb#13408): set per-table allow_auto_snapshot on the scylla_manager keyspace instead.
        db.set_configuration_options({'auto_snapshot': False})
        # Fixed last octet .201 can't collide with managed nodes .1-.N; ports are shared, the IP is what differs.
        prefix = cluster.get_ipprefix()
        db.populate(1, ipprefix=prefix, ipformat=prefix + "20%d")
        return db

    @property
    def db_cluster(self):
        """The manager's own DB cluster, or None if it was never created."""
        return self._get_db_cluster(create=False)

    def start_db(self):
        db = self._get_db_cluster(create=True)
        if not db.nodelist():
            raise NodeError(f"{MANAGER_DB_NAME} cluster has no nodes, remove {db.get_path()} and retry")
        node = db.nodelist()[0]
        if not node.is_running():
            db.start(wait_for_binary_proto=True)
        self.db_hosts = [node.address()]

    def stop_db(self, gently=True):
        # Data is kept; the next start() restarts the DB on the same dir.
        try:
            db = self._get_db_cluster(create=False)
        except Exception:
            # A corrupt helper dir must not block Cluster.remove(); kill it by pidfile instead.
            logging.exception("failed to load %s, stopping it by pidfile", MANAGER_DB_NAME)
            self._kill_db_by_pidfile(gently)
            return
        if db is not None:
            db.stop(gently=gently)

    def _kill_db_by_pidfile(self, gently):
        db_path = os.path.join(self.scylla_cluster.get_path(), MANAGER_DB_NAME)
        for pidfile in glob.glob(os.path.join(db_path, 'node*', 'cassandra.pid')):
            try:
                with open(pidfile) as f:
                    pid = int(f.read().strip())
                # The pidfile may be stale; only signal a process running from this dir.
                if any(db_path in arg for arg in psutil.Process(pid).cmdline()):
                    os.kill(pid, signal.SIGTERM if gently else signal.SIGKILL)
            except (OSError, ValueError, psutil.Error):
                pass

    def start(self):
        if not getattr(self.scylla_cluster, 'manager_own_db', False):
            return self._start_manager()
        spawned_before = self._process_scylla_manager
        try:
            self.start_db()
            return self._start_manager()
        except BaseException:
            # Cleanup failures must not mask the original error.
            # A manager this call did not spawn may be a stale PID from a previous run: don't signal it.
            if self._process_scylla_manager is not spawned_before:
                self._cleanup(self.stop)
            self._cleanup(self.stop_db)
            raise

    @staticmethod
    def _cleanup(stop):
        try:
            stop(gently=False)
        except Exception:
            logging.exception("failed to clean up after a failed scylla-manager start")

    def _start_manager(self):
        # some configurations are set post initialisation (cluster id) so
        # we are forced to update the config prior to calling start
        self._update_config(self.install_dir)
        # check process is not running
        if self._pid:
            try:
                os.kill(self._pid, 0)
                return
            except OSError:
                pass

        log_file = os.path.join(self._get_path(), 'scylla-manager.log')
        scylla_log = open(log_file, 'a')

        if os.path.isfile(self._get_pid_file()):
            os.remove(self._get_pid_file())

        args = [os.path.join(self._get_path(), 'bin', 'scylla-manager'),
                '--config-file', os.path.join(self._get_path(), 'scylla-manager.yaml')]
        self._process_scylla_manager = subprocess.Popen(args, stdout=scylla_log,
                                                stderr=scylla_log,
                                                close_fds=True)
        self._process_scylla_manager.poll()
        with open(self._get_pid_file(), 'w') as pid_file:
            pid_file.write(str(self._process_scylla_manager.pid))

        api_interface = common.parse_interface(self._get_api_address(), 5080)
        # With more nodes in cluster it may take longer for the manager to start HTTP server
        timeout = 300
        if not common.check_socket_listening(api_interface, timeout=timeout):
            raise Exception("scylla manager interface %s:%s is not listening after %s seconds, scylla manager may have failed to start."
                          % (api_interface[0], api_interface[1], timeout))

        return self._process_scylla_manager

    def stop(self, gently):
        if self._process_scylla_manager:
            if gently:
                try:
                    self._process_scylla_manager.terminate()
                except OSError:
                    pass
            else:
                try:
                    self._process_scylla_manager.kill()
                except OSError:
                    pass
        else:
            if self._pid:
                signal_mapping = {True: signal.SIGTERM, False: signal.SIGKILL}
                try:
                    os.kill(self._pid, signal_mapping[gently])
                except OSError:
                    pass

    def sctool(self, cmd, ignore_exit_status=False):
        sctool = os.path.join(self._get_path(), 'bin', 'sctool')
        args = [sctool, '--api-url', f"http://{self._get_api_address()}/api/v1"]
        args += cmd
        p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        stdout, stderr = p.communicate()
        exit_status = p.wait()
        if exit_status != 0 and not ignore_exit_status:
            raise Exception(" ".join(args), exit_status, stdout, stderr)
        return stdout, stderr

    def agent_check_location(self, location_list, extra_config_file_list=None):
        agent_bin = os.path.join(self._get_path(), 'bin', 'scylla-manager-agent')
        locations_names = ','.join(location_list)
        agent_conf = os.path.join(self.scylla_cluster.get_path(), 'node1/conf/scylla-manager-agent.yaml')  # noqa: F841
        args = [agent_bin, "check-location", "-L", str(locations_names)]
        if extra_config_file_list:
            for config_file in extra_config_file_list:
                args.extend(["-c", config_file])
        p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        stdout, stderr = p.communicate()
        exit_status = p.wait()
        if exit_status != 0:
            raise Exception(" ".join(args), exit_status, stdout, stderr)
        return stdout, stderr

    def agent_download_files(self, node, location_list, snapshot_tag, keyspace_filter_list=None, dry_run=False):
        """
        The function receives a node object, bucket location list and a snapshot tag
        and afterwards uses the agent's download-files command to download the snapshot
        files to the node's upload directory.
        optional:
            - keyspace_filter_list: list of glob strings. only the files of keyspaces
            that match the glob filters will be downloaded.
            - dry_run: The requested files will not be downloaded, but instead the agent
            will print out the names of the backed up tables and the size of their snapshots
        """
        node_id = node.hostid()
        agent_config_file = os.path.join(node.get_path(), "conf/scylla-manager-agent.yaml")
        agent_bin = os.path.join(self._get_path(), 'bin', 'scylla-manager-agent')
        locations_names = ','.join(location_list)
        args = [agent_bin, "download-files", "-c", agent_config_file, "-n",  node_id, "-L", str(locations_names),
                "--mode", "upload", "-T", snapshot_tag, "-d", os.path.join(node.get_path(), "data")]
        if keyspace_filter_list:
            args.extend(["-K", ",".join(keyspace_filter_list)])
        if dry_run:
            args.append("--dry-run")

        print(f"Issuing: {args}")
        p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        stdout, stderr = p.communicate()
        exit_status = p.wait()
        if exit_status != 0:
            raise Exception(" ".join(args), exit_status, stdout, stderr)
        return stdout, stderr
