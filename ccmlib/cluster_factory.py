import logging
import os

from ruamel.yaml import YAML

from ccmlib import common, repository
from ccmlib.cluster import Cluster
from ccmlib.dse_cluster import DseCluster
from ccmlib.scylla_cluster import ScyllaCluster
from ccmlib.scylla_docker_cluster import ScyllaDockerCluster
from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster, PodmanNetworkTopology
from ccmlib.node import Node


class ClusterFactory():

    @staticmethod
    def load(path, name):
        cluster_path = os.path.join(path, name)
        filename = os.path.join(cluster_path, 'cluster.conf')
        with open(filename, 'r') as f:
            data = YAML().load(f)
        try:
            install_dir = None
            scylla_manager_install_path = data.get('scylla_manager_install_path')
            if 'install_dir' in data and 'docker_image' not in data:
                install_dir = data['install_dir']
                repository.validate(install_dir)
            if install_dir is None and 'cassandra_dir' in data:
                install_dir = data['cassandra_dir']
                repository.validate(install_dir)
            # The podman check MUST precede 'docker_image' (podman clusters save it
            # too). 'podman_cluster' is persisted before populate() adds a topology.
            if 'network_topology' in data or data.get('podman_cluster'):
                net_topo_data = data.get('network_topology') or {}
                # top-level shaping options win, so cluster and topology never disagree
                shaping = {k: data.get(k, net_topo_data.get(k, default)) for k, default in
                           (('inter_rack_delay_ms', 1), ('inter_dc_delay_ms', 50), ('packet_loss_percent', 0.0))}
                cluster = ScyllaPodmanCluster(
                    path, data['name'],
                    docker_image=data.get('docker_image'),
                    **shaping,
                    pinning=data.get('pinning', False),
                    create_directory=False,
                )
                if net_topo_data:
                    cluster.network_topology = PodmanNetworkTopology.from_dict(cluster.network_cluster_name(), {**net_topo_data, **shaping})
                # populate() is never called on load; wire the shared managers so
                # loaded nodes get working log streaming.
                cluster._ensure_managers()
                if 'loaders' in data:
                    from ccmlib.scylla_loaders import LoaderSet
                    cluster.loader_set = LoaderSet.from_dict(cluster, data['loaders'])
            elif 'docker_image' in data and data['docker_image']:
                cluster = ScyllaDockerCluster(path, data['name'], docker_image=data['docker_image'],
                                              container_runtime=data.get('container_runtime'),
                                              install_dir=install_dir, create_directory=False)
            # scylla_version is saved only for relocatable clusters, and lets setup() re-download a deleted install
            elif 'scylla_version' in data or common.isScylla(install_dir):
                cluster = ScyllaCluster(path, data['name'], install_dir=install_dir, create_directory=False,
                                        manager=scylla_manager_install_path, cassandra_version=data.get('scylla_version', None))
                # Restore scylla_mode if it was saved (for non-relocatable builds)
                if 'scylla_mode' in data:
                    cluster.scylla_mode = data['scylla_mode']
            elif common.isDse(install_dir):
                cluster = DseCluster(path, data['name'], install_dir=install_dir, create_directory=False)
            else:
                cluster = Cluster(path, data['name'], install_dir=install_dir, create_directory=False)
            node_list = data['nodes']
            seed_list = data['seeds']
            if 'partitioner' in data:
                cluster.partitioner = data['partitioner']
            if 'config_options' in data:
                cluster._config_options = data['config_options']
            if 'log_level' in data:
                cluster._Cluster__log_level = data['log_level']
            if 'use_vnodes' in data:
                cluster.use_vnodes = data['use_vnodes']
            if 'ipprefix' in data:
                cluster.ipprefix = data['ipprefix']
            # Monitoring port offsets derive from id, and _update_config() writes it back.
            if 'id' in data:
                cluster.id = data['id']

            # Restore monitoring settings
            if 'monitoring_enabled' in data:
                cluster.monitoring_enabled = data['monitoring_enabled']
            if 'monitoring_dir' in data:
                cluster.monitoring_dir = data['monitoring_dir']
            if 'grafana_port' in data:
                cluster.grafana_port = data['grafana_port']
            if 'prometheus_port' in data:
                cluster.prometheus_port = data['prometheus_port']
            if 'alertmanager_port' in data:
                cluster.alertmanager_port = data['alertmanager_port']
            if 'monitoring_alertmanager' in data:
                cluster.monitoring_alertmanager = data['monitoring_alertmanager']
            if 'monitoring_bind_address' in data:
                cluster.monitoring_bind_address = data['monitoring_bind_address']
            if 'monitoring_runtime' in data:
                cluster.monitoring_runtime = data['monitoring_runtime']

        except KeyError as k:
            raise common.LoadError("Error Loading " + filename + ", missing property:" + str(k))

        for node_name in node_list:
            cluster.nodes[node_name] = Node.load(cluster_path, node_name, cluster)
        for seed_name in seed_list:
            seed_node = cluster.nodes.get(seed_name)
            if seed_node:
                cluster.seeds.append(seed_node)
            else:
                logging.warning("Seed node %s not found in cluster %s" % (seed_name, cluster.name))


        return cluster
