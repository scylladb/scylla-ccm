import os
import shlex
import types
import warnings
from shutil import copyfile
from subprocess import check_call, run, PIPE
import logging

from ruamel.yaml import YAML

from ccmlib.scylla_cluster import ScyllaCluster
from ccmlib.scylla_node import ScyllaNode
from ccmlib.node import Status
from ccmlib import common
from ccmlib.container_client import (
    get_container_client,
    ContainerClientError,
    ContainerImageNotFoundError,
    ContainerLogManager,
)

LOGGER = logging.getLogger("ccm")


class ScyllaDockerCluster(ScyllaCluster):
    def __init__(self, *args, **kwargs):
        super(ScyllaDockerCluster, self).__init__(*args, **kwargs)
        self.docker_image = kwargs['docker_image']
        self.container_runtime = kwargs.get('container_runtime', None)
        self._container_client = None
        self._log_manager = None
        self.cluster_network = None

        # Podman requires fully-qualified image names (no short names)
        if '/' in self.docker_image and '.' not in self.docker_image.split('/')[0]:
            client = self.get_container_client()
            if client.is_podman:
                self.docker_image = f'docker.io/{self.docker_image}'

        # Validate Docker image
        self._validate_docker_image()
        
        # Setup cluster network for isolation
        self._setup_cluster_network()
    
    def get_container_client(self):
        """Get or create the container client instance."""
        if self._container_client is None:
            try:
                self._container_client = get_container_client(self.container_runtime)
                LOGGER.info(f"Using container runtime: {self._container_client.runtime_name}")
            except ContainerClientError as e:
                LOGGER.error(f"Failed to initialize container client: {e}")
                raise
        return self._container_client

    def get_log_manager(self):
        """Get or create the shared log-streaming manager for this cluster's containers."""
        if self._log_manager is None:
            self._log_manager = ContainerLogManager(self.get_container_client())
        return self._log_manager
    
    def _validate_docker_image(self):
        """Validate that the Docker image exists or can be pulled."""
        try:
            client = self.get_container_client()
            if not client.image_exists(self.docker_image):
                LOGGER.info(f"Docker image '{self.docker_image}' not found locally, attempting to pull...")
                if not client.pull_image(self.docker_image):
                    raise ContainerImageNotFoundError(
                        f"Failed to pull Docker image '{self.docker_image}'. "
                        "Please check the image name and your network connection."
                    )
        except ContainerClientError as e:
            LOGGER.warning(f"Could not validate Docker image: {e}")
            # Continue anyway - the error will surface when trying to run containers
    
    def _setup_cluster_network(self):
        """Create an isolated network for this cluster."""
        try:
            client = self.get_container_client()
            # Use cluster name as network name (sanitized)
            network_name = f"ccm-{self.name}"
            # Replace invalid characters
            network_name = network_name.replace('_', '-').lower()
            
            if client.create_network(network_name):
                self.cluster_network = network_name
                LOGGER.info(f"Created cluster network: {network_name}")
            else:
                LOGGER.warning(f"Could not create cluster network, will use default network")
        except ContainerClientError as e:
            LOGGER.warning(f"Failed to setup cluster network: {e}")
            # Continue without custom network

    def get_install_dir(self):
        return None

    def get_node_ip(self, nodeid):
        try:
            return self.nodelist()[nodeid-1].address()
        except IndexError:
            # HACK:
            # in case we don't have the node yet in the nodelist, we fallback to the formatted ip address,
            # even that it's not correct one, but we need this for `Cluster.add_node()`
            return super().get_node_ip(nodeid)

    def remove(self, node=None, wait_other_notice=False, other_nodes=None, remove_node_dir=True,
               keep_monitoring=False, keep_loaders=False):
        # Remove containers first, before super().remove() deletes node dirs
        # and before removing the network (containers must disconnect first).
        # Batched into one/few `rm` calls instead of one subprocess per node.
        victims = [node] if node is not None else list(self.nodes.values())
        targets = [ref for n in victims if (ref := (n.pid or n.docker_name))]
        if targets:
            client = self.get_container_client()
            # A failed batch returns its whole chunk (some already removed); retry
            # one by one, warn but never raise so cluster state is still cleaned up.
            try:
                failed = client.remove_containers(targets, force=True, volumes=True, chunk_size=10)
            except ContainerClientError as e:
                LOGGER.warning(f"Failed to remove containers: {e}")
                failed = targets
            for target in failed:
                try:
                    client.remove_container(target, force=True, volumes=True, check=True)
                except ContainerClientError as e:
                    LOGGER.warning(f"Failed to remove container {target}: {e}")

        # keep_loaders: docker clusters don't support loaders, nothing to keep.
        super(ScyllaDockerCluster, self).remove(node=node, wait_other_notice=wait_other_notice,
                                                 other_nodes=other_nodes, remove_node_dir=remove_node_dir,
                                                 keep_monitoring=keep_monitoring)

        # Clean up cluster network after containers are gone
        if self.cluster_network:
            if node is None and keep_monitoring:
                self._detach_kept_monitoring()
            try:
                client = self.get_container_client()
                client.remove_network(self.cluster_network)
            except ContainerClientError as e:
                LOGGER.warning(f"Failed to remove cluster network: {e}")

    def create_node(self, name, auto_bootstrap,
                    storage_interface, jmx_port, remote_debug_port,
                    initial_token, save=True, binary_interface=None, thrift_interface=None):
        if thrift_interface is not None:
            warnings.warn("thrift_interface is deprecated and will be removed in a future version", DeprecationWarning, stacklevel=2)

        return ScyllaDockerNode(name, self, auto_bootstrap,
                                storage_interface, jmx_port, remote_debug_port,
                                initial_token, save=save, binary_interface=binary_interface,
                                scylla_manager=self._scylla_manager)

    def _update_config(self, install_dir=None):
        node_list = [node.name for node in list(self.nodes.values())]
        seed_list = [node.name for node in self.seeds]
        filename = os.path.join(self.get_path(), 'cluster.conf')
        docker_image = self.docker_image
        yaml = YAML()
        with open(filename, 'w') as f:
            config_data = {
                'name': self.name,
                'nodes': node_list,
                'seeds': seed_list,
                'partitioner': self.partitioner,
                'config_options': self._config_options,
                'id': self.id,
                'ipprefix': self.ipprefix,
                'docker_image': docker_image,
                **self._monitoring_config(),
            }
            # Save container runtime if specified
            if self.container_runtime:
                config_data['container_runtime'] = self.container_runtime
            if self.cluster_network:
                config_data['cluster_network'] = self.cluster_network
            yaml.dump(config_data, f)

    def remove_dir_with_retry(self, path):
        """Remove directory with retry, handling Docker file permissions."""
        try:
            client = self.get_container_client()
            # Use busybox container to fix permissions
            client.run_container(
                image='busybox',
                name=f'ccm-chmod-{os.path.basename(path)}',
                volumes={path: '/node'},
                command=['chmod', '-R', '777', '/node'],
                detach=False,
                remove=True,
            )
        except ContainerClientError as e:
            LOGGER.warning(f"Failed to fix permissions using container: {e}")
            # Fallback to old method
            runtime = self.get_container_client().runtime_name
            run(['bash', '-c', f'{runtime} run --rm -v {path}:/node busybox chmod -R 777 /node'],
                stdout=PIPE, stderr=PIPE)

        super(ScyllaDockerCluster, self).remove_dir_with_retry(path)

    @staticmethod
    def is_docker():
        return True


CONTAINER_WORKDIR = '/workdir'


class ScyllaDockerNode(ScyllaNode):
    def __init__(self, *args, **kwargs):
        kwargs['save'] = False
        # This line should appear before the "super" method
        self.share_directories = ['data', 'commitlogs', 'hints', 'view_hints', 'saved_caches', 'keys', 'logs', 'workdir']
        super(ScyllaDockerNode, self).__init__(*args, **kwargs)
        self.base_data_path = self.get_path()
        self.local_base_data_path = os.path.join(self.get_path(), 'data')
        self.local_yaml_path = os.path.join(self.get_path(), 'conf')
        dir_name = self.cluster.get_path().split("/")[-2].lstrip('.')
        self.docker_name = f'{dir_name}-{self.cluster.name}-{self.name}'
        self.jmx_port = "7199"  # The old CCM code expected to get a string and not int
        self.log_thread = None
        self._has_jmx = None  # Detected during create_docker

    @property
    def has_jmx(self):
        """Whether this Docker image has scylla-jmx. Detected during create_docker."""
        return bool(self._has_jmx)

    def get_container_client(self):
        """Get the container client from the cluster."""
        return self.cluster.get_container_client()

    def get_log_manager(self):
        """Get the shared log-streaming manager from the cluster."""
        return self.cluster.get_log_manager()

    def _get_effective_workdir(self):
        # Short container-side path for the cql.m socket; the base class's /tmp
        # symlink for long paths can't be followed by SELinux-confined containers.
        return CONTAINER_WORKDIR

    def _get_directories(self):
        dirs = {}
        for dir_name in self.share_directories + ['conf']:  # conf dir is handle in other way in `update_yaml()`
            dirs[dir_name] = os.path.join(self.get_path(), dir_name)
        return dirs


    def is_scylla(self):
        return True

    @staticmethod
    def is_docker():
        return True

    def read_scylla_yaml(self):
        conf_file = os.path.join(self.get_conf_dir(), common.SCYLLA_CONF)
        yaml = YAML()
        with open(conf_file, 'r') as f:
            return yaml.load(f)

    def update_yaml(self):
        """Extract and update scylla.yaml configuration."""
        if not os.path.exists(f'{self.local_yaml_path}/scylla.yaml'):
            # Copy all the content of /etc/scylla out of the image using container client
            try:
                client = self.get_container_client()
                
                # Start a temporary container to extract config
                temp_name = f'ccm-extract-config-{self.docker_name}'
                container_id = client.run_container(
                    image=self.cluster.docker_image,
                    name=temp_name,
                    command=['tail', '-f', '/dev/null'],
                    detach=True,
                )
                
                # Copy config files from container
                runtime = client.runtime_name
                run(['bash', '-c',
                     f'{runtime} container cp -a "{container_id}:/etc/scylla/" - | '
                     f'tar --keep-old-files -x --strip-components=1 -C {self.local_yaml_path}'],
                    stdout=PIPE, stderr=PIPE, universal_newlines=True)
                
                # Stop and remove temporary container
                client.stop_container(container_id)
                client.remove_container(container_id)
                
            except ContainerClientError as e:
                LOGGER.error(f"Failed to extract config from Docker image: {e}")
                # Fallback to old method
                runtime = self.get_container_client().runtime_name
                run(['bash', '-c', f"""
                        ID=$({runtime} run --rm -d {self.cluster.docker_image} tail -f /dev/null) ;
                        {runtime} container cp -a "${{ID}}:/etc/scylla/" - | tar --keep-old-files -x --strip-components=1 -C {self.local_yaml_path} ;
                        {runtime} stop ${{ID}}
                    """], stdout=PIPE, stderr=PIPE, universal_newlines=True)
        
        super(ScyllaDockerNode, self).update_yaml()

        conf_file = os.path.join(self.get_conf_dir(), common.SCYLLA_CONF)
        data = self.read_scylla_yaml()

        data['api_address'] = '0.0.0.0'
        if 'alternator_port' in data or 'alternator_https_port' in data:
            data['alternator_address'] = "0.0.0.0"

        data['data_file_directories'] = [os.path.join(self.base_data_path, 'data')]
        data['commitlog_directory'] = os.path.join(self.base_data_path, 'commitlogs')
        data['schema_commitlog_directory'] = os.path.join(self.base_data_path, 'commitlogs', 'schema')
        for directory in ['hints', 'view_hints', 'saved_caches']:
            data[f'{directory}_directory'] = os.path.join(self.base_data_path, directory)


        server_encryption_options = data.get("server_encryption_options", {})
        if server_encryption_options:
            keys_dir_path = os.path.join(self.get_path(), "keys")
            for key, file_path in list(server_encryption_options.items()):
                if os.path.isfile(file_path):
                    file_name = os.path.split(file_path)[1]
                    copyfile(src=file_path, dst=os.path.join(keys_dir_path, file_name))
                    server_encryption_options[key] = os.path.join(self.base_data_path, "keys", file_name)
        with open(conf_file, 'w') as f:
            YAML().dump(data, f)

    def create_docker(self, args):
        """Create and start the Docker container for this node."""
        if not self.pid:
            try:
                client = self.get_container_client()
                
                # Determine seeds
                node1 = self.cluster.nodelist()[0]
                if not self.name == node1.name:
                    seeds = f"--seeds {node1.network_interfaces['storage'][0]}"
                else:
                    seeds = ''
                
                # Read scylla.yaml to get ports
                scylla_yaml = self.read_scylla_yaml()
                
                # Prepare port mappings
                ports = {}
                if 'alternator_port' in scylla_yaml:
                    port = str(scylla_yaml['alternator_port'])
                    ports[port] = port
                if 'alternator_https_port' in scylla_yaml:
                    port = str(scylla_yaml['alternator_https_port'])
                    ports[port] = port

                # Prepare volume mounts — mount the whole node dir (workdir) at itself
                # nodes created before workdir was shared lack it; podman rejects a missing bind source
                os.makedirs(os.path.join(self.get_path(), 'workdir'), exist_ok=True)
                volumes = {
                    self.local_yaml_path: '/etc/scylla',
                    '/tmp': '/tmp',
                    self.get_path(): self.get_path(),
                    os.path.join(self.get_path(), 'workdir'): CONTAINER_WORKDIR,
                }

                mount_paths_str = ' '.join(
                    ['/etc/scylla'] + [os.path.join(self.get_path(), d)
                                       for d in self.share_directories if d != 'logs']
                )
                entrypoint_script = (
                    # Fix ownership of host-mounted directories
                    f'chown -R scylla:scylla {mount_paths_str} ; '
                    # Disable autorestart on scylla-server
                    'echo "autorestart=false" >> /etc/supervisord.conf.d/scylla-server.conf ; '
                    # Disable autorestart on scylla-jmx if present
                    'test -f /etc/supervisord.conf.d/scylla-jmx.conf && '
                    'echo "autorestart=false" >> /etc/supervisord.conf.d/scylla-jmx.conf ; '
                    # Launch the original entrypoint
                    'exec /docker-entrypoint.py'
                )

                # Build command (scylla args passed after entrypoint)
                command = []
                if seeds:
                    command.extend(seeds.split())
                command.extend(args)


                # Append scylla args to the entrypoint script
                if command:
                    entrypoint_script += ' ' + shlex.join(command)

                # Run container as root so the entrypoint can fix
                # ownership of host-mounted volumes before launching
                # docker-entrypoint.py (which handles user switching)
                self.pid = client.run_container(
                    image=self.cluster.docker_image,
                    name=self.docker_name,
                    volumes=volumes,
                    ports=ports if ports else None,
                    network=self.cluster.cluster_network,
                    entrypoint='/bin/bash',
                    command=['-c', entrypoint_script],
                    user='0',
                    cap_add=['SYS_NICE', 'IPC_LOCK', 'SYS_RAWIO'],
                    # label=disable: scylla must reach the /tmp workdir symlink, which can't be relabeled
                    security_opt=['seccomp=unconfined', 'label=disable'],
                    detach=True,
                )

                LOGGER.info(f"Started Docker container for node '{self.name}': {self.pid[:12]}")

            except ContainerClientError as e:
                LOGGER.error(f"Failed to create Docker container: {e}")
                raise BaseException(f'Failed to create docker {self.docker_name}: {e}')

            # Start log streaming
            self.get_log_manager().start_stream(self.pid, os.path.join(self.get_path(), 'logs', 'system.log'))
            self.log_thread = True

            self.watch_log_for("supervisord started with", from_mark=0, timeout=30)

            # Detect if scylla-jmx is available in this image
            client = self.get_container_client()
            rc, _, _ = client.exec_command(
                self.pid,
                ['test', '-f', '/etc/supervisord.conf.d/scylla-jmx.conf']
            )
            self._has_jmx = (rc == 0)

        # start_stream is a no-op while a stream runs; restarts one that exited
        self.get_log_manager().start_stream(self.pid, os.path.join(self.get_path(), 'logs', 'system.log'))
        self.log_thread = True

        # Get container IP address
        client = self.get_container_client()
        address = client.get_container_ip(self.pid, network=self.cluster.cluster_network)
        if address:
            self.network_interfaces = {k: (address, v[1]) for k, v in list(self.network_interfaces.items())}
        else:
            LOGGER.warning(f"Could not get IP address for container {self.pid}")

    def service_start(self, service_name):
        """Start a service inside the container using supervisorctl."""
        try:
            client = self.get_container_client()
            returncode, stdout, stderr = client.exec_command(
                self.pid,
                ['supervisorctl', 'start', service_name]
            )
            if returncode != 0:
                # supervisorctl start returns non-zero for ALREADY_STARTED
                # and during state transitions — only log at debug level
                LOGGER.debug(f'supervisorctl start {service_name}: rc={returncode} stdout={stdout!r} stderr={stderr!r}')
        except ContainerClientError as e:
            LOGGER.error(f'Failed to start service {service_name}: {e}')

    def service_stop(self, service_name):
        """Stop a service inside the container using supervisorctl."""
        try:
            client = self.get_container_client()
            returncode, stdout, stderr = client.exec_command(
                self.pid,
                ['supervisorctl', 'stop', service_name]
            )
            if returncode != 0:
                LOGGER.debug(stdout)
                LOGGER.error(f'Service {service_name} failed to stop with error\n{stderr}')
        except ContainerClientError as e:
            LOGGER.error(f'Failed to stop service {service_name}: {e}')

    def service_status(self, service_name):
        """Get the status of a service inside the container.

        Note: supervisorctl status returns non-zero for any state other than
        RUNNING (e.g. STARTING, STOPPED, FATAL), so we parse stdout regardless
        of the exit code.
        """
        try:
            client = self.get_container_client()
            returncode, stdout, stderr = client.exec_command(
                self.pid,
                ['supervisorctl', 'status', service_name]
            )
            # Parse supervisorctl output (format: "service_name STATUS ...")
            # even on non-zero exit, since non-RUNNING states return non-zero
            parts = stdout.split()
            if len(parts) > 1:
                LOGGER.debug(f'[{self.name}] service_status({service_name}): {parts[1]}')
                return parts[1]
            LOGGER.debug(f'[{self.name}] service_status({service_name}): rc={returncode} stdout={stdout!r} stderr={stderr!r}')
            return "DOWN"
        except ContainerClientError as e:
            LOGGER.error(f'[{self.name}] Failed to get status of {service_name}: {e}')
            return "DOWN"

    def show(self, only_status=False, show_cluster=True):
        """
        Print infos on this node configuration.
        """
        self.__update_status()
        indent = ''.join([" " for i in range(0, len(self.name) + 2)])
        print(f"{self.name}: {self.__get_status_string()}")
        if not only_status:
            if show_cluster:
                print(f"{indent}{'cluster'}={self.cluster.name}")
            print(f"{indent}{'auto_bootstrap'}={self.auto_bootstrap}")
            if self.network_interfaces['binary'] is not None:
                print(f"{indent}{'binary'}={self.network_interfaces['binary']}")
            print(f"{indent}{'storage'}={self.network_interfaces['storage']}")
            print(f"{indent}{'jmx_port'}={self.jmx_port}")
            print(f"{indent}{'remote_debug_port'}={self.remote_debug_port}")
            print(f"{indent}{'initial_token'}={self.initial_token}")
            if self.pid:
                print(f"{indent}{'pid'}={self.pid}")

    def __get_status_string(self):
        if self.status == Status.UNINITIALIZED:
            return f"{Status.DOWN} ({'Not initialized'})"
        else:
            return self.status

    def _update_config(self):
        dir_name = self.get_path()
        if not os.path.exists(dir_name):
            return
        filename = os.path.join(dir_name, 'node.conf')
        docker_id = self.pid if self.pid else None
        docker_name = self.docker_name if self.docker_name else ''
        values = {
            'name': self.name,
            'status': self.status,
            'auto_bootstrap': self.auto_bootstrap,
            'interfaces': self.network_interfaces,
            'jmx_port': self.jmx_port,
            'docker_id': docker_id,
            'docker_name': docker_name,
            'install_dir': '',
        }
        if self.initial_token:
            values['initial_token'] = self.initial_token
        if self.remote_debug_port:
            values['remote_debug_port'] = self.remote_debug_port
        if self.data_center:
            values['data_center'] = self.data_center
        if self.workload is not None:
            values['workload'] = self.workload
        with open(filename, 'w') as f:
            YAML().dump(values, f)

    @staticmethod
    def filter_args(args):
        cleaned_args = []
        overprovisioned = None
        # args[:3] is the launcher preamble; pass every scylla flag through so
        # SCYLLA_EXT_OPTS isn't silently dropped (the entrypoint forwards unknown args).
        rest = args[3:]
        i = 0
        while i < len(rest):
            arg = rest[i]
            values = [rest[i + 1]] if i + 1 < len(rest) and not rest[i + 1].startswith('--') else []
            i += 1 + len(values)
            # the entrypoint only accepts 0/1 for these
            if arg in ('--developer-mode', '--overprovisioned', '--io-setup') and values:
                values = [{'true': '1', 'yes': '1', 'false': '0', 'no': '0'}.get(values[0].lower(), values[0])]
            # ccm appends a bare one even if SCYLLA_EXT_OPTS set it; an explicit value wins
            if arg == '--overprovisioned':
                overprovisioned = values or overprovisioned or ['1']
                continue
            # the image's SCYLLA_ARGS sets these; passing them again makes scylla exit.
            # ccm itself always passes --log-to-stdout, so only warn for the others.
            if arg == '--log-to-stdout':
                continue
            if arg in ('--log-to-syslog', '--network-stack'):
                LOGGER.warning(f"Ignoring {arg} for docker node: set by the scylla image")
                continue
            cleaned_args += [arg] + values
        if overprovisioned:
            cleaned_args += ['--overprovisioned'] + overprovisioned
        return cleaned_args

    def _start_scylla(self, args, marks, update_pid, wait_other_notice,
                      wait_normal_token_owner, wait_for_binary_proto, ext_env):

        args = self.filter_args(args)
        LOGGER.debug(f"[{self.name}] _start_scylla: args={args}")
        # TODO: handle the cases args are changing between reboots (if there are any like that)
        self.create_docker(args)
        LOGGER.debug(f"[{self.name}] _start_scylla: container created, pid={self.pid[:12]}")

        scylla_status = self.service_status('scylla')
        if scylla_status.upper() not in ('RUNNING', 'STARTING'):
            LOGGER.debug(f"[{self.name}] _start_scylla: starting scylla (was {scylla_status})")
            self.service_start('scylla')

        if wait_other_notice:
            for node, mark in marks:
                node.watch_log_for_alive(self, from_mark=mark)

        if wait_for_binary_proto:
            LOGGER.debug(f"[{self.name}] _start_scylla: waiting for CQL binary interface...")
            try:
                self.wait_for_binary_interface(from_mark=self.mark, process=self._process_scylla, timeout=420)
            except TimeoutError as e:
                if not self.wait_for_bootstrap_repair(from_mark=self.mark):
                    raise e

        # Return an object with a .pid attribute to satisfy the caller (ScyllaNode.start)
        return types.SimpleNamespace(pid=self.pid, stderr=None, stdout=None, returncode=0)

    def do_stop(self, gently=True):
        """
        Stop the node.
          - gently: Let Scylla and Scylla JMX clean up and shut down properly.
            Otherwise do a 'kill -9' which shuts down faster.
        """
        if not self.pid:
            return
        if gently:
            if self.has_jmx:
                self.service_stop('scylla-jmx')
            self.service_stop('scylla')
        else:
            try:
                client = self.get_container_client()
                # Get scylla PID and kill it
                returncode, stdout, stderr = client.exec_command(
                    self.pid,
                    ['bash', '-c', 'kill -9 `supervisorctl pid scylla`']
                )
                LOGGER.debug(f"Kill scylla: {stdout}")

                if self.has_jmx:
                    # Get scylla-jmx PID and kill it
                    returncode, stdout, stderr = client.exec_command(
                        self.pid,
                        ['bash', '-c', 'kill -9 `supervisorctl pid scylla-jmx`']
                    )
                    LOGGER.debug(f"Kill scylla-jmx: {stdout}")
            except ContainerClientError as e:
                LOGGER.error(f"Failed to kill processes: {e}")

    def clear(self, *args, **kwargs):
        """Clear node data, handling Docker file permissions."""
        try:
            client = self.get_container_client()
            # Use busybox container to fix permissions
            client.run_container(
                image='busybox',
                name=f'ccm-clear-{self.docker_name}',
                volumes={self.get_path(): '/node'},
                command=['chmod', '-R', '777', '/node'],
                detach=False,
                remove=True,
            )
        except ContainerClientError as e:
            LOGGER.warning(f"Failed to fix permissions: {e}")
            # Fallback to old method
            runtime = self.get_container_client().runtime_name
            run(['bash', '-c', f'{runtime} run --rm -v {self.get_path()}:/node busybox chmod -R 777 /node'],
                stdout=PIPE, stderr=PIPE)

        super(ScyllaDockerNode, self).clear(*args, **kwargs)

    def remove(self):
        """Remove the Docker container."""
        container_ref = self.pid or self.docker_name
        if container_ref:
            try:
                client = self.get_container_client()
                client.remove_container(container_ref, force=True, volumes=True)
            except ContainerClientError as e:
                LOGGER.debug(f"Failed to remove container {container_ref}: {e}")

    def _start_jmx(self, data):
        if not self.has_jmx:
            return
        jmx_status = self.service_status('scylla-jmx')
        if jmx_status.upper() not in ('RUNNING', 'STARTING'):
            self.service_start('scylla-jmx')

    def is_running(self):
        """
        Return true if the node is running
        """
        self.__update_status()
        return self.status == Status.UP or self.status == Status.DECOMMISSIONED

    def is_live(self):
        """
        Return true if the node is live (it's run and is not decommissioned).
        """
        self.__update_status()
        return self.status == Status.UP

    def __update_status(self):
        if self.pid is None:
            if self.status == Status.UP or self.status == Status.DECOMMISSIONED:
                self.status = Status.DOWN
            return

        scylla_status = self.service_status('scylla')
        if scylla_status and scylla_status.upper() in ('RUNNING', 'STARTING'):
            self.status = Status.UP
        else:
            self.status = Status.DOWN
        self._update_config()

    def wait_for_binary_interface(self, **kwargs):
        """Wait for CQL interface by watching the log.

        Skip the host-side socket check since the container IP is on an
        isolated network not reachable from the host.
        """
        self.watch_log_for("Starting listening for CQL clients", **kwargs)

    def nodetool(self, cmd, capture_output=True, wait=True, timeout=None, verbose=True):
        """Run nodetool inside the Docker container."""
        client = self.get_container_client()
        nodetool_cmd = [client.runtime_name, 'exec', '-i', self.pid,
                        'nodetool', '-h', 'localhost']
        nodetool_cmd.extend(cmd.split())
        return self._do_run_nodetool(nodetool_cmd, capture_output, wait, timeout, verbose)

    def _wait_java_up(self, ip_addr, jmx_port):
        # TODO: do a better implementation of it
        return True

    def _update_pid(self, process):
        pass

    def get_tool(self, toolname):
        """Get command to run a tool in the Docker container."""
        client = self.get_container_client()
        return [client.runtime_path, 'exec', '-i', f'{self.pid}', f'{toolname}']

    def _find_cmd(self, command_name):
        return self.get_tool(command_name)

    def get_sstables(self, *args, **kwargs):
        return super(ScyllaDockerNode, self).get_sstables(*args, **kwargs)

    def get_env(self):
        return os.environ.copy()

    def copy_config_files(self):
        # no need to copy any config file, since we are running in docker, and everything is available inside it
        pass

    def import_config_files(self):
        self.update_yaml()

    def kill(self, __signal):
        """Send a signal to the Scylla process in the container."""
        try:
            client = self.get_container_client()
            client.exec_command(
                self.pid,
                ['bash', '-c', f'kill -{__signal} `supervisorctl pid scylla`']
            )
        except ContainerClientError as e:
            LOGGER.error(f"Failed to send signal {__signal}: {e}")

    def unlink(self, file_path):
        """Unlink a file using a temporary container."""
        try:
            client = self.get_container_client()
            client.run_container(
                image='busybox',
                name=f'ccm-unlink-{os.path.basename(file_path)}',
                volumes={file_path: file_path},
                command=['rm', file_path],
                detach=False,
                remove=True,
            )
        except ContainerClientError as e:
            LOGGER.warning(f"Failed to unlink {file_path}: {e}")
            # Fallback
            runtime = self.get_container_client().runtime_name
            run(['bash', '-c', f'{runtime} run --rm -v {file_path}:{file_path} busybox rm {file_path}'],
                stdout=PIPE, stderr=PIPE)

    def chmod(self, file_path, permissions):
        """Change file permissions using a temporary container."""
        try:
            client = self.get_container_client()
            client.run_container(
                image='busybox',
                name=f'ccm-chmod-{os.path.basename(file_path)}',
                volumes={file_path: file_path},
                command=['chmod', '-R', str(permissions), file_path],
                detach=False,
                remove=True,
            )
        except ContainerClientError as e:
            LOGGER.warning(f"Failed to chmod {file_path}: {e}")
            runtime = self.get_container_client().runtime_name
            run(['bash', '-c',
                 f'{runtime} run --rm -v {file_path}:{file_path} busybox chmod -R {permissions} {file_path}'],
                stdout=PIPE, stderr=PIPE)

    def rmtree(self, path):
        """Remove a directory tree, handling Docker permissions."""
        try:
            client = self.get_container_client()
            client.run_container(
                image='busybox',
                name=f'ccm-rmtree-{os.path.basename(path)}',
                volumes={self.get_path(): '/node'},
                command=['chmod', '-R', '777', '/node'],
                detach=False,
                remove=True,
            )
        except ContainerClientError as e:
            LOGGER.warning(f"Failed to fix permissions before rmtree: {e}")
            # Fallback
            runtime = self.get_container_client().runtime_name
            run(['bash', '-c', f'{runtime} run --rm -v {self.get_path()}:/node busybox chmod -R 777 /node'],
                stdout=PIPE, stderr=PIPE)

        super(ScyllaDockerNode, self).rmtree(path)
